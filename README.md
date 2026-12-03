# Global News Monitor

Global News Monitor helps you see where events are being reported around the world, how reporting changes over time, and which articles you can follow to learn more. I built it as an independent project while studying CMDA at Virginia Tech. It was my first time building and deploying a live dashboard.

**[Open the live dashboard](https://global-news-monitor.northcentralus.cloudapp.azure.com/)** · **[Read the development story](docs/DEVELOPMENT_JOURNEY.md)**

The public site runs v1.2.0. [v1.2.0 GitHub release](https://github.com/fegalvan/Global-News-Monitor/releases/tag/v1.2.0) · [v1.2 production validation](docs/V1.2_PRODUCTION_VALIDATION.md)

The **v1.3 candidate** adds article headlines from GDELT's Knowledge Graph, headline search, six pages of coverage, and faster worldwide map queries. It has completed a local Linux rehearsal; the public site is still on v1.2. [What changed](docs/V1.3_VALIDATION.md) · [Linux test results and remaining rollout checks](docs/V1.3_LINUX_VALIDATION.md)

## What you can explore

- Use the **map** or country selector to see where event records are concentrated. A country profile shows its most reported locations and opens a country-specific view of the coverage.
- Use **Trends** to compare equal periods. An available comparison shows how each category contributed to the difference and lets you open coverage for the period you want to inspect.
- Open **News coverage** to explore original GDELT links by country, category, and time. Switch between varied sources and most recent links, and open each record’s coded details. **Event records** shows the underlying entries individually.

The GDELT Project identifies events in news coverage using automated coding. Its records reflect which sources it collects and how those sources report. The same article can produce several records, and differences in record counts say more about reporting patterns than the severity of what happened. [GDELT Events codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf)

## How it works

Every 15 minutes a Python scheduler collects GDELT's Events exports, cleans the records and writes them to PostgreSQL with PostGIS. FastAPI queries that database when the dashboard requests data. Caddy serves the React frontend and forwards API requests over the same HTTPS address.

![Live v1.2 architecture](docs/architecture-v12.svg)

I run the application on an Azure Ubuntu VM (IaaS) and use a separate managed Azure PostgreSQL server (PaaS). Docker Compose runs three application containers on the VM, while Azure manages the database platform and backups. PostgreSQL retains 17 days of event detail and 90 days of hourly history in production. The v1.3 candidate adds an independent headline worker using the same backend image. [Technical walkthrough](docs/TECHNICAL_WALKTHROUGH.md) · [Local Docker setup](docs/LOCAL_DEVELOPMENT.md#local-docker-rehearsal).

## Project notes

| If you want to see… | Start here |
| --- | --- |
| How the project grew from a Python script to a live dashboard | [Development journey](docs/DEVELOPMENT_JOURNEY.md) |
| How the data, map, and comparisons work | [Technical walkthrough](docs/TECHNICAL_WALKTHROUGH.md) |
| How to run and test the project yourself | [Local setup](docs/LOCAL_DEVELOPMENT.md) |
| Request parameters and response shapes | [API reference](docs/API_REFERENCE.md) |
| Azure setup, roles, monitoring, backups, and recovery | [Deployment guide](docs/DEPLOYMENT.md) |
| What was verified at each release | [v1.1](docs/V1.1_VALIDATION.md) · [v1.2 local](docs/V1.2_VALIDATION.md) · [v1.2 quality](docs/V1.2_QUALITY_VALIDATION.md) · [v1.2 production](docs/V1.2_PRODUCTION_VALIDATION.md) · [v1.3 local](docs/V1.3_VALIDATION.md) · [v1.3 Linux](docs/V1.3_LINUX_VALIDATION.md) |
| How I investigated source quality and headlines | [News relevance audit](docs/NEWS_RELEVANCE_AUDIT.md) · [Feed research](docs/V1.3_FEED_RESEARCH.md) · [Related coverage](docs/V1.3_RELATED_FOLLOWUP.md) |
| Production health and security maintenance | [December 2 audit](docs/2026-12-02_PRODUCTION_HEALTH_AUDIT.md) · [Security and maintenance](docs/SECURITY.md) |
