# Global News Monitor

Global News Monitor helps you see where events are being reported around the world, how reporting changes over time, and which articles you can follow to learn more. I built it as an independent project while studying CMDA at Virginia Tech. It was my first time building and deploying a live dashboard.

**[Open the live dashboard](https://global-news-monitor.northcentralus.cloudapp.azure.com/)** · **[Read the development story](docs/DEVELOPMENT_JOURNEY.md)**

The live dashboard runs **[v1.5.2](https://github.com/fegalvan/Global-News-Monitor/releases/tag/v1.5.2)** ([validation and rollout](docs/V1.5.2_VALIDATION.md#production-rollout)), featuring fixed post-country search and browser history, the **Cartographic Desk** Night Ops layout, exact grid-cell inspection (`GET /map/cell`), optional proportional symbols and independent USGS earthquake overlays, tie-diverse **Latest Batch Feed** ordering, and the **World Window & Observations** panel (NASA EPIC, NOAA METAR, USGS M4.5+, and curated official links). Branch `release/v1.5.3` prepares the **[v1.5.3 security & resilience maintenance candidate](docs/V1.5.3_VALIDATION.md)** (awaiting release authorization) plus early notes for **[v2.0](docs/V2.0_OPPORTUNITIES.md)**.

## What you can explore

- Use the **Global Activity Map** (switch between event grid cells, country totals, proportional symbols, or independent USGS M4.5+ quakes, or jump by region) or country selector to see where event records are concentrated. Clicking a grid square opens its cell breakdown and newest eight records.
- Use **Latest Batch Feed** to scan the newest 240 titled links next to the map, compare matching headlines across hostnames within 30 minutes, interleave tied record times across sites, and inspect hostname concentration in the sample.
- Use **Trends** to compare equal periods. An available comparison shows how each category contributed to the difference and lets you open coverage for the period you want to inspect.
- Open **Coverage** to explore original GDELT links by country, category, and time. Switch between varied sources and most recent links, and open each record’s coded details. **Records** shows the underlying entries individually.

![Live Global News Monitor v1.5.2 dashboard on Azure showing China selected with the Cartographic Desk map and Latest Batch Feed](docs/dashboard-v152-live.png)

*Live v1.5.2 screenshot on Azure (December 30, 2026, 22:14 UTC): China selected (3,006 geolocated records, 96/96 exports complete) with independent catalog search and tie-diverse Latest Batch Feed.*

The GDELT Project identifies events in news coverage using automated coding. Its records reflect which sources it collects and how those sources report. The same article can produce several records, and differences in record counts say more about reporting patterns than the severity of what happened. [GDELT Events codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf)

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
| What was verified at each release | [v1.1](docs/V1.1_VALIDATION.md) · [v1.2 production](docs/V1.2_PRODUCTION_VALIDATION.md) · [v1.3 local](docs/V1.3_VALIDATION.md) · [v1.3 Linux](docs/V1.3_LINUX_VALIDATION.md) · [v1.3 production](docs/V1.3_PRODUCTION_VALIDATION.md) · [v1.4](docs/V1.4_VALIDATION.md#production-rollout) · [v1.5.0](docs/V1.5_VALIDATION.md#production-rollout) · [v1.5.1](docs/V1.5.1_VALIDATION.md#production-rollout) · [v1.5.2](docs/V1.5.2_VALIDATION.md#production-rollout) · [v1.5.3 candidate](docs/V1.5.3_VALIDATION.md) · [v2.0 ideas](docs/V2.0_OPPORTUNITIES.md) |
| How I investigated source quality and headlines | [News relevance audit](docs/NEWS_RELEVANCE_AUDIT.md) · [Feed research](docs/V1.3_FEED_RESEARCH.md) · [Related coverage](docs/V1.3_RELATED_FOLLOWUP.md) |
| Production health and security maintenance | [December 2 audit](docs/2026-12-02_PRODUCTION_HEALTH_AUDIT.md) · [Security and maintenance](docs/SECURITY.md) |
