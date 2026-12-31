# Global News Monitor

Global News Monitor (GNM) is a live dashboard for exploring how news is reported around the world. You can see where events are being reported, compare how coverage changes over time, and follow links to the original articles to learn more. The dashboard collects new event data from the GDELT Project every 15 minutes.

I built GNM as an independent project while studying Computational Modeling and Data Analytics (CMDA) at Virginia Tech. It was my first time building and deploying a live dashboard, and it gave me a chance to apply what I was learning about data analysis to a project that works with real, continuously changing data.

**[Open the live dashboard](https://global-news-monitor.northcentralus.cloudapp.azure.com/)** · **[Read the development story](docs/DEVELOPMENT_JOURNEY.md)**

The live dashboard runs **[v2.0.0](https://github.com/fegalvan/Global-News-Monitor/releases/tag/v2.0.0)**. Earlier versions focused on showing where events were being reported and how many records were coming in. With v2.0, I wanted to go a little further. If reporting about a country suddenly increases, is it because more news outlets are covering it, or because the same articles are producing more records? What are those articles actually talking about, and how does coverage of a story develop over time?

## What's new in v2.0.0

One of the biggest changes in this release was expanding how I use GDELT's two datasets:

> **GDELT Events tells us *what happened and where*, while GKG (Global Knowledge Graph) tells us *what the news is talking about and how it's being reported*.**

Before v2.0, I mainly used GKG to recover article headlines and language. Since the application was already downloading these files, I was able to extract more information from them without increasing download bandwidth.

- **Article context:** Articles now include information about their themes and tone. For example, GNM can identify coverage related to floods, earthquakes, or other natural disasters and show whether the language in an article is more positive or negative. Tone describes how an article is written, not how serious an event is. [Method](docs/V2_GKG.md)
- **Coverage and trends:** I added counts of distinct news sources and records per article URL, along with 3- and 6-hour comparisons and historical baselines. If record counts rise but the number of sources stays about the same, that gives us a different picture than a story being picked up by many new outlets. [Methods](docs/V2_SIGNALS.md)
- **Shared URLs:** A new map layer connects countries that are coded in the same article URLs. This helps you explore which countries appear together in news coverage. The lines represent shared reporting, not physical movement or political relationships.
- **Story timelines:** You can follow how coverage of a story develops as additional news outlets pick it up. I also improved how similar headlines are grouped so that repetitive website templates are less likely to be mistaken for a shared story. [Methods](docs/V2_STORIES.md)
- **World Window:** I wanted this section to feel more like a live view of the world than an archive of older articles. It now brings together GOES satellite imagery, NASA EPIC views of Earth, NASA EONET natural events, USGS earthquake data, NOAA airport weather, National Weather Service alerts, and upcoming space launches. These observations are kept separate from GDELT news counts and link back to their original sources.

I also spent time researching GDELT Mentions, relationships between geographic locations associated with actors, and more advanced ways to group stories and identify unusual reporting patterns. Some of the early results were promising, but I wanted more independent testing before adding them to the live dashboard. I documented what I found so I can build on it in future releases. [Research findings](docs/V2_DATA_PILOTS.md) · [Phase 3 research](docs/V2_PHASE3.md)

Before releasing v2.0, I ran 209 Python tests and 48 frontend tests, all of which passed. I also tested the database changes and the ability to roll back the release against a dataset of 1.5 million records. The new features run on the same Azure infrastructure as the previous version. [Validation report](docs/V2_VALIDATION.md)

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
