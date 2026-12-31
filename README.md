# Global News Monitor

Global News Monitor helps you see where events are being reported around the world, how reporting changes over time, and which articles you can follow to learn more. I built it as an independent project while studying CMDA at Virginia Tech. It was my first time building and deploying a live dashboard.

**[Open the live dashboard](https://global-news-monitor.northcentralus.cloudapp.azure.com/)** · **[Read the development story](docs/DEVELOPMENT_JOURNEY.md)**

The live dashboard runs **[v2.0.0](https://github.com/fegalvan/Global-News-Monitor/releases/tag/v2.0.0)**. In this release, I added article tone and themes, 3- and 6-hour reporting comparisons, a map overlay for shared news coverage, story timelines, and live satellite and environmental observations.

## What's new in v2.0.0

> **GDELT Events tells us *what happened and where*, while GKG (Global Knowledge Graph) tells us *what the news is talking about and how it's being reported*.**

Before v2.0, I used GKG mainly to recover article headlines and language. The headline worker was already downloading the archives, so I expanded it to extract more context without increasing download bandwidth.

- **Article context:** GKG tone and themes, including natural disaster classifications. Tone measures the language in an article, not event severity. [Method](docs/V2_GKG.md)
- **Coverage and trends:** unique source counts, records per URL, matched 3- and 6-hour comparisons, and historical baselines. These help distinguish increases in reporting from repeated records. [Methods](docs/V2_SIGNALS.md)
- **Shared URLs:** a map overlay connecting countries coded in the same article URLs. These connections represent shared reporting, not diplomatic ties or movement.
- **Story timelines:** see when new outlets pick up a story, with improved grouping to account for repetitive website templates. [Methods](docs/V2_STORIES.md)
- **World Window:** live GOES satellite imagery, NASA EPIC and EONET, USGS earthquakes, NOAA airport weather, NWS alerts, upcoming launches, and links to original observation sources.

I also investigated GDELT Mentions, geographic actor pairs, and more advanced story clustering and statistical scoring. I kept these experiments out of production until they can be tested on stronger independent datasets. [Research findings](docs/V2_DATA_PILOTS.md) · [Phase 3 research](docs/V2_PHASE3.md)

The release passed 209 Python tests and 48 frontend tests, with migration and rollback checks against 1.5 million records. It uses the existing Azure infrastructure. [Validation report](docs/V2_VALIDATION.md)

## What you can explore

- Use the **Global Activity Map** (switch between event grid cells, country totals, proportional symbols, shared URLs, or independent earthquake and natural event overlays, or jump by region) or country selector to see where event records are concentrated. Clicking a grid square opens its cell breakdown and newest eight records.
- Use **Latest Batch Feed** to scan the newest 240 titled links next to the map, compare matching headlines across hostnames within 30 minutes, interleave tied record times across sites, inspect hostname concentration, and follow story pickup across sources.
- Use **Trends** to compare equal 3-hour, 6-hour, daily, or weekly periods. An available comparison shows how each category contributed to the difference and lets you open coverage for the period you want to inspect.
- Open **Coverage** to explore original GDELT links by country, category, and time. Switch between varied sources and most recent links, and open each record’s coded details. **Records** shows the underlying entries individually.
- Open **World Window** for satellite imagery, natural events, weather alerts, and upcoming launches, separate from GDELT news counts.

![Live Global News Monitor v1.5.3 dashboard on Azure showing China selected](docs/dashboard-v153-live.png)

*Earlier v1.5.3 dashboard screenshot on Azure (December 31, 2026). The live dashboard now runs v2.0.0.*

The GDELT Project identifies events in news coverage using automated coding. Its records reflect which sources it collects and how those sources report. The same article can produce several records, and differences in record counts say more about reporting patterns than the severity of what happened. GNM reads two GDELT datasets: **Events**, which says what happened and where, and the **Global Knowledge Graph (GKG)**, which reads the article itself and says what it is talking about and with what tone. [GDELT Events codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf) · [GKG 2.1 codebook](https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf)

## How it works

Every 15 minutes a Python scheduler collects GDELT's Events exports, cleans the records and writes them to PostgreSQL with PostGIS. FastAPI queries that database when the dashboard requests data. Caddy serves the React frontend and forwards API requests over the same HTTPS address.

I kept the same Azure setup for v2.0. The independent headline worker now extracts GKG tone and themes alongside titles, and FastAPI uses the existing hourly summaries and stored records for the new comparisons. The World Window uses separate public observation feeds.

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
| What was verified at each release | [v1.1](docs/V1.1_VALIDATION.md) · [v1.2 production](docs/V1.2_PRODUCTION_VALIDATION.md) · [v1.3 local](docs/V1.3_VALIDATION.md) · [v1.3 Linux](docs/V1.3_LINUX_VALIDATION.md) · [v1.3 production](docs/V1.3_PRODUCTION_VALIDATION.md) · [v1.4](docs/V1.4_VALIDATION.md#production-rollout) · [v1.5.0](docs/V1.5_VALIDATION.md#production-rollout) · [v1.5.1](docs/V1.5.1_VALIDATION.md#production-rollout) · [v1.5.2](docs/V1.5.2_VALIDATION.md#production-rollout) · [v1.5.3](docs/V1.5.3_VALIDATION.md#production-rollout) · [v2.0](docs/V2_VALIDATION.md) |
| v2.0 design & measurement notes | [GKG context](docs/V2_GKG.md) · [Short windows & shared reporting](docs/V2_SIGNALS.md) · [Story timeline & guards](docs/V2_STORIES.md) · [Phase 3 research plan](docs/V2_PHASE3.md) · [v2.0 ideas](docs/V2.0_OPPORTUNITIES.md) · [Data pilots](docs/V2_DATA_PILOTS.md) |
| How I investigated source quality and headlines | [News relevance audit](docs/NEWS_RELEVANCE_AUDIT.md) · [Feed research](docs/V1.3_FEED_RESEARCH.md) · [Related coverage](docs/V1.3_RELATED_FOLLOWUP.md) |
| Production health and security maintenance | [December 2 audit](docs/2026-12-02_PRODUCTION_HEALTH_AUDIT.md) · [Security and maintenance](docs/SECURITY.md) |
