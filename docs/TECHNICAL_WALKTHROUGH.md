# Global News Monitor technical walkthrough

I wrote this walkthrough for someone who wants to understand the implementation, including someone with a programming or data background who has not built a full web application before. The [development journey](DEVELOPMENT_JOURNEY.md) follows the project in order. Here I go further into the code, SQL, and math behind the decisions. The live site runs **[v2.0.0](V2_VALIDATION.md)**. I’ve kept earlier measurements with the release where I measured them.

## How the pieces fit together

I think of GNM as two processes: collecting data continuously, and answering questions when someone opens the dashboard. They share a database but do not have to run at the same time.

```mermaid
flowchart TD
    E["GDELT Events: coded actions and locations"] --> P["Python Events collector"]
    G["GDELT GKG: titles, themes and tone"] --> W["Python article worker"]
    P --> D[("Azure PostgreSQL + PostGIS")]
    W --> D
    B["Visitor's browser: React"] <-->|HTTPS| C["Caddy"]
    C -->|Serves built frontend| B
    C <-->|API requests| A["FastAPI"]
    A <-->|SQL queries| D
```

The collectors, FastAPI and Caddy run in Docker containers on an Azure Linux VM. PostgreSQL is a separate managed Azure service. React runs in the visitor's browser, not in the database or Python worker.

| Technology | Why I use it |
| --- | --- |
| Python | Download, clean and store incoming data. |
| PostgreSQL | Keep records and answer structured questions using SQL. |
| PostGIS | Add geographic operations to PostgreSQL. |
| FastAPI | Let the browser request filtered data without connecting to the database directly. |
| React, TypeScript and Vite | Build the interactive dashboard and package it as static files. |
| Caddy | Serve those files, route API requests and manage HTTPS. |
| Docker Compose | Run the application services together with consistent configuration. |

For example, choosing Vietnam on the map sends a request through Caddy to FastAPI. FastAPI queries PostgreSQL for the selected time range and country, and React uses the returned JSON to update the map and charts. Meanwhile, the collectors can continue importing new exports independently.

## From an export to a dashboard row

The application collects GDELT 2.0 Event exports. A record encodes an actor, an
action, and often a second actor and a location extracted from media coverage.
The original source link is a reference to that coverage. One report can yield
many records, and a dashboard count measures coded GDELT records.

A country selection is a good way to follow the pieces. The browser asks for
records and summaries for one country and time range. FastAPI checks those
filters and passes them to SQL. PostgreSQL can count from stored hourly totals
or return the original rows behind a link. Both views start with the same
imported files.

```mermaid
sequenceDiagram
    participant S as Scheduler
    participant G as GDELT
    participant P as Python collector
    participant D as PostgreSQL
    S->>P: Run every 15 minutes
    P->>G: Find newest export
    P->>D: Check which files are complete
    loop Missing eligible exports
        P->>G: Download ZIP
        P->>D: Save raw and normalized rows
        P->>D: Mark export complete after successful writes
    end
```

## Ingestion and checkpointing

Suppose the collector saves 500 rows and then loses its connection. It needs
to remember both the rows it saved and whether it finished the file. The
event identity constraint answers the first question. The export checkpoint
answers the second.

This is an example of ETL (extract, transform, load): I extract a published file, transform its fields into consistent types, and load the records into PostgreSQL. Being able to retry the same file without doubling the counts is called idempotency. Keeping the original fields alongside the normalized records also gives the data lineage: a way to trace a result back to what was actually supplied.

- [`src/connectors/gdelt/export_client.py`](../src/connectors/gdelt/export_client.py)
  reads the latest export pointer, chooses the Events ZIP, normalizes the
  legacy GDELT host to HTTPS on Google Cloud Storage, and retries transient
  connection errors, HTTP 429, and selected 5xx responses with exponential
  delay. It streams the ZIP to a spooled temporary file.
- [`src/connectors/gdelt/export_parser.py`](../src/connectors/gdelt/export_parser.py)
  extracts the export's UTC timestamp from its filename. It reads the
  tab-delimited Events file one row at a time and keeps the source fields
  needed by the application. Invalid short rows go to the parser error
  callback.
- [`normalize_event_for_insert`](../src/ingestion/transform.py) converts
  dates, numeric values, country codes, and identifiers to usable types. The
  dashboard's record time prefers `DATEADDED`, then uses `SQLDATE` at UTC
  midnight, then the export time. The separately stored occurrence date has
  day-level precision. The raw JSONB payload preserves the extracted fields,
  including the source URL and original CAMEO code.
- [`validate_and_clean_event`](../src/ingestion/validation.py) normalizes actor
  names, clears malformed codes and invalid coordinate pairs, bounds average
  media tone, and records quality flags. Obvious future outliers are dropped.
  The pipeline records parser and validation drops in `dropped_events`.
- [`ingest_export`](../src/pipeline/ingest_service.py) claims one timestamped
  checkpoint and processes rows in configurable batches. It commits each
  batch so an interruption can leave committed records. It commits the
  quality snapshot, checkpoint completion, and successful run status together
  after the file finishes. This distinction matters when interpreting
  freshness or a chart during recovery.

`build_dedupe_key` prefers GDELT's global event ID. If absent, it hashes a
normalized combination of report date, actors, action, location, and tone.
A unique PostgreSQL index on `(source, dedupe_key)` and
`INSERT ... ON CONFLICT DO NOTHING` enforce deduplication in the database.
[`insert_raw_and_normalized_batch`](../src/ingestion/repository.py) uses raw IDs
returned by the insert to create normalized records in the same transaction.
Retrying an interrupted export skips rows that were already committed. The
deterministic hash is an identity fallback and cannot tell whether differently
coded reports describe the same real-world event.

If the collector stops after committing its first batch, the raw and normalized
rows from that batch are already saved. The checkpoint for the file stays
unfinished. On retry, the unique index skips the saved rows. Completing the
checkpoint tells the dashboard the whole export has been processed.

## Classification

GDELT codes actions using CAMEO, a dictionary of event types. GNM groups
those detailed actions into broader categories for the dashboard. The
original code is still available when a category needs more explanation.

[`categorize_event`](../src/domain/events/categorization.py) applies cyber
rules, then crisis rules, then a mapping from the two-digit CAMEO root to the
dashboard's primary categories. Cyber and crisis overrides look for specific
terms in actor names, the location label, and the last three URL path segments.
The rules use word boundaries and keep publisher names and URL query parameters
out of this inference. Generic intelligence sharing and appeals follow their
CAMEO root unless the available context supports an override. Root `15`, which
describes military or police posture, now contributes to Conflict & military.
The dashboard uses Statements & diplomacy for the broad group of statements,
appeals, consultation, and related actions. An unmatched code falls back to
politics with a low rule score and a recorded reason. `category_confidence`
is assigned by the rule and has no empirical probability calibration. The
rules infer only from recorded metadata. [Quality follow-up](V1.2_QUALITY_VALIDATION.md)

[`get_event_label`](../src/main.py) uses the pinned dictionary for the exact
CAMEO code and shortens a few descriptions for display. Unrecognized codes
show as unknown. The event feed exposes both the label and the original code.

## Persistence and important queries

When I started keeping the data in PostgreSQL, I needed to preserve what GDELT supplied while making it easier to query. Keys connect the original and normalized rows; constraints protect record identity, and indexes help find subsets without reading every row. Transactions let related changes succeed or fail together. An Alembic migration records a change to the database structure so both a fresh database and an upgraded one can reach the same schema.

| Table | Purpose and relationships |
| --- | --- |
| `ingestion_runs` | One row per attempted export, with status, counts, and completion time. |
| `gdelt_export_checkpoints` | One row per source and export timestamp, with attempts, failure state, and coverage. |
| `raw_events` | Preserved parsed fields and flags. Each row belongs to an ingestion run. |
| `normalized_events` | One query-oriented row per raw event. Its generated `location_point` is PostGIS geography in SRID 4326. |
| `dropped_events` | Parser and validation rejects linked to the run. |
| `data_quality_audit` | Per-export quality counts and percentages recorded at completion. |
| `analytics_spike_snapshot` | A migrated schema artifact. The current spike route computes results from stored events at request time. |

The migration chain in [`migrations/versions`](../migrations/versions) creates
these tables and indexes. Revision 0005 widens the Alembic version column
before recording its 38-character revision ID. The PostgreSQL integration
fixture applies the actual chain to a dedicated database.

- [`fetch_events`](../src/ingestion/dashboard_queries.py) narrows rows using
  an inclusive event start and exclusive end. It orders by timestamp and ID
  descending and uses the pair as a cursor. The query fetches one extra row
  to decide whether another page exists. The join to raw detail happens
  after choosing the page. Equal timestamps are common in a 15-minute batch,
  which makes the ID tiebreaker necessary.
- [`fetch_analytics`](../src/ingestion/dashboard_queries.py) combines hourly
  totals and raw counts for partial edge hours into summary metrics, UTC
  buckets, countries, and categories. It also joins the expected 15-minute slot
  calendar to export checkpoints to report coverage by bucket. Coverage is
  independent of country and category and uses export time. The same source
  slot can contain records with different normalized timestamps.
- [`fetch_freshness`](../src/ingestion/dashboard_queries.py) reads the newest
  completed source checkpoint, latest completed ingestion run, latest
  normalized record time, and latest reported date. A backfill can advance
  run completion while leaving the newest source timestamp unchanged.
- The time, country/time, category/time, and category/country/time indexes
  support the filter paths. The normalized-to-raw unique index supports
  joins and ordered cleanup by raw ID. The GiST index supports potential
  geographic predicates. The existing grid query uses numeric arithmetic on
  latitude and longitude after filtering. See [index SQL](../sql/stage3_indexes.sql).

## Legacy statistical API

[`SPIKES_SQL`](../src/ingestion/repository.py) groups recent events by
country name and category, keeping groups with at least 10 recent records and
a historical baseline. The baseline uses observed UTC daily counts from the
15 days preceding the selected end, excluding the selected recent window.
Days with no recorded events for the group are excluded. The z-score is
$(r - \bar{x}) / \sigma$, where $r$ is the recent count and $\sigma$ is the
population standard deviation of those daily counts. It is null for a flat
baseline. Lift is $r / \bar{x}$. A roughly 24-hour selection is easiest to
interpret because the recent and baseline units then match. Partial days,
missing exports, and changes in media coverage can shift both measures. The
z-score is descriptive and has no calibrated significance threshold.

[`TENSION_SQL`](../src/ingestion/repository.py) groups actors and category for
records with Goldstein score at or below −5, retaining groups with at least
three records. It displays count, average, and minimum. The historical API
field names `avg_tone` and `worst_tone` refer to Goldstein scale here.
Goldstein scores describe CAMEO action types. They differ from the GDELT
average media tone field stored on the raw record.

The `momentum` CLI command is a diagnostic for observed rates. It divides
the last three hours of records by three and the last 24 hours by 24. The
v1.2 correction fixes the earlier denominator of eight. The windows overlap
and the CLI includes partial observations, so trends on the dashboard use
the coverage-gated matched periods below.

## Frontend

React runs in the visitor's browser. FastAPI runs on the server: it accepts a country and date range, executes the relevant SQL and returns JSON. TypeScript describes the shape of the returned data; Vite builds the frontend into static files, which Caddy serves in production. The frontend bundle never needs a database password.

Choosing a new country can leave several requests in flight. The browser
keeps the panels tied to the accepted selection and cancels requests that no
longer belong to it.

[`App.tsx`](../frontend/src/App.tsx) owns the country, category, and time
controls. It resolves one UTC window for every panel. The server enforces
a 30-day maximum. Country, category, and time filters are reflected in the
address bar so a reload or shared link restores the same selection.
[`useDashboard.ts`](../frontend/src/useDashboard.ts) requests
analytics and the first page together, aborts obsolete
requests, and resets the event cursor when selections change. On a failed
refresh it retains the last successful result for the same selection and
shows an error message. History, map, profile, briefing headlines, and coverage have
independent loading and error states. The initial page loads `/briefing`
beside the map; the `/coverage` request starts when someone scrolls to it
or follows its dashboard link.

[`ActivityMap.tsx`](../frontend/src/ActivityMap.tsx) renders bundled Natural
Earth boundaries in Leaflet and draws occupied cells on one canvas in
**Grid** mode, or fills country polygons from active filtered `/analytics`
totals in **Countries** mode. The canvas sits above the geography and leaves
pointer clicks available to the country boundaries. A coordinate-based lookup
supplies the cell tooltip. Five fixed count bands use progressively brighter
colors so the same count looks consistent across time windows and viewport
sizes; unmatched or duplicated catalogue labels stay gray. Region quick-focus
controls pan the map client-side without extra API calls. Country
clicks resolve to a GDELT code only where the boundary name can be matched.
[`mapGeometry.ts`](../frontend/src/mapGeometry.ts) unwraps polygons at the
antimeridian to avoid lines across the entire map. The chart component uses
Recharts. It plots only full UTC buckets with all expected source slots
completed, even if a partial bucket contains events. This prevents a final
15-minute slice from reading like a drop in the hourly activity rate.
Fully covered buckets with no matching reports show zero.

The browser checks freshness once a minute while visible. A new processed
source export moves the rolling window as a unit. The file's timestamp
identifies its batch slot and the checkpoint records the wall-clock ingestion
completion. GDELT can publish a batch before its filename timestamp.
An ahead-of-clock source slot extends the exclusive end just enough to include
that batch without labeling the containing chart bucket complete.
Custom ranges stay fixed. An event link is rendered only for an HTTP(S)
source URL.

## Scheduling, recovery, and deployment

[`sync_recent_exports`](../src/pipeline/scheduled_ingest.py) anchors a bounded
search to the latest published file. It searches 24 hours by default and
attempts up to eight exports per invocation. Completed or expired checkpoints
are skipped, failed attempts cool down for 15 minutes to four hours, and
in-range processing attempts can be reclaimed after the 30-minute stale
threshold. If the plan overflows, one slot is reserved for the newest eligible
export. The selected batch runs in timestamp order. A missing object or
unreadable archive is recorded and deferred while the plan moves on. A
systemic network or database failure exits so the next scheduled run can retry.

A session-level advisory lock covers the full plan and retention. Manual
imports use the same lock. The scheduled runner reuses the session, so the
existing per-export lock can be acquired and released without giving up the
outer lock. The local and VM scheduler limits a child invocation to 12 minutes.
The Render cron applies the same bound. A termination closes the database
session and releases its advisory lock. The checkpoint persists for recovery.

The production templates retain about 17 days of raw, normalized, and rejected
event detail. The job prunes bounded batches and marks older completed
checkpoints expired. PostgreSQL autovacuum can reuse space from deleted rows.
Checkpoints, run records, and quality summaries remain as smaller operational
records. See the [deployment guide](DEPLOYMENT.md) for cost, sizing, and rollout.

### From an image to a running application

A VM provides a whole computer and operating system. A Linux container is an isolated environment for a running process, sharing the host's Linux kernel rather than booting another full operating system. An image contains the files and dependencies needed to create a container. Docker Engine is the software that manages the images and containers.

| Image built from | Services created by Compose | What runs inside |
| --- | --- | --- |
| [Backend Dockerfile](../deploy/Dockerfile.api) | `api`, `scheduler`, optional `article_enrichment` | Same Python application, different commands |
| [Web Dockerfile](../deploy/Dockerfile.web) | `web` | Caddy and the built React files |
| [Database Dockerfile](../deploy/Dockerfile.postgres) | `postgres` (local only) | PostgreSQL and PostGIS |

[`compose.yaml`](../compose.yaml) defines services, commands, volumes, networking and restart policies. The [Azure overlay](../deploy/compose.azure.yaml) disables the embedded database unless explicitly enabled and supplies separate restricted database connections and additional runtime security settings.

The scheduler illustrates the difference between running an application and scheduling work. Docker keeps the scheduler container running, but the Python script inside runs a cycle, waits for the remainder of the 15-minute interval, then repeats. The optional title worker has its own loop. FastAPI and Caddy remain available for requests; the visible browser checks freshness periodically. The restart policy helps recover a process that exits, but it is not the collection schedule.

In Azure production, Docker Compose on one North Central US VM runs Caddy,
FastAPI, and [`run_scheduler.py`](../scripts/run_scheduler.py). Caddy
terminates HTTPS, serves the Vite build, and forwards `/api/` to FastAPI
over the Compose network. The browser uses one origin for both. The
only public web ports are Caddy's 80 and 443. SSH accepts keys from an
operator IP, and FastAPI has no host port.

![Earlier v1.2 architecture: Caddy, FastAPI and scheduler on the VM, PostgreSQL outside it](architecture-v12.svg)

*The [v1.3 deployment](#page-titles-and-worldwide-map-queries-in-v13) below adds the optional headline worker on the same VM.*

*The arrows show requests and data movement, not a sequence of containers starting.*

### Two Azure services, two management models

Both services are hosted by Azure, but the responsibilities are different. The application VM is **Infrastructure as a Service (IaaS)**: Azure supplies virtual hardware, while I manage Ubuntu, Docker, software updates, and application deployment. The PostgreSQL Flexible Server is **Platform as a Service (PaaS)**: Azure operates the database platform and handles routine maintenance and backups; I still manage data, roles, configuration, schema, and PostGIS. PostGIS is an extension to PostgreSQL, not a third server. The application connects to the database over hostname-verified TLS.

PostgreSQL lives on an Azure Flexible Server with PostGIS. Keeping the
database separate leaves the 1 GiB VM's memory available for serving
requests and processing exports. It also separates database backups and
updates from app deploys. The database firewall accepts the VM's exact
static IPv4, and the connections verify the PostgreSQL server certificate
and hostname. [`compose.azure.yaml`](../deploy/compose.azure.yaml) uses
separate credentials for FastAPI and ingestion. The
[`azure-roles.sql`](../deploy/azure-roles.sql) grants SELECT to the API
on four tables and permits only the worker's required writes. A separate
owner applies Alembic migrations and has no credential in either running
container.

The scheduler starts with the VM's Docker services and polls every 15
minutes. This is separate from the browser's freshness polling. A closed
tab, a local computer shutdown, or an API restart does not stop collection.
The VM's memory was enough to run the services during launch, but the
Caddy build spent much of its time swapping during Go linking. Compiling
the patched binary off-host and scanning the packaged Linux image kept
build-time memory pressure away from the running app.
The [deployment guide](DEPLOYMENT.md#azure-production-deployment) covers
the resource sizing, billing meters, and production checks.

### Local rehearsal, ports, and storage

![Local Docker Desktop rehearsal with its own database](architecture-local.svg)

On Windows, Docker Desktop uses WSL 2 to provide the Linux engine. The Azure VM has its own independent Docker Engine. Starting or stopping my local project does not change Azure. The rehearsal combines the production-style overlay with a local override, embedded database, separate credentials, and named volumes. Caddy is the browser's entry point: `8445:443` means port 8445 on the host forwards to port 443 inside the container (HTTPS). `8185:80` maps local HTTP to port 80. The API and database stay on the internal network with no published host ports. Certificate trust for the local site is separate from the public certificate on Azure.

An image is reusable; a named volume is where persistent runtime data lives. PostgreSQL keeps data in `postgres-data`, and Caddy keeps certificate and runtime state in `caddy-data` and `caddy-config`. Stopping the Compose project preserves these volumes; deleting them would remove their associated local state. Azure's managed database storage and backups are independent of the application containers. [Local instructions](LOCAL_DEVELOPMENT.md#local-docker-rehearsal) · [Linux rehearsal](V1.3_LINUX_VALIDATION.md)

## Where to start when debugging

1. Check `/api/health` for API liveness and `/api/health/ready` for recent
   successful ingestion. A live service can still have an empty or stale feed.
2. Compare `/api/freshness` and the chart's checkpoint coverage. A recent run
   can coexist with an old source export or gaps in the selected history.
3. Run `python -m src.main runs` or inspect cron output. Look for a failed
   export, a skipped advisory lock, or an upstream outage.
4. Use `EXPLAIN (ANALYZE, BUFFERS)` on a representative filtered query. The
   time range, category selectivity, and index statistics all affect the plan.
5. Follow one event from its raw snapshot through `raw_event_id` and check
   its original CAMEO code, rule reason, and validation flags when a row
   looks surprising.

## v1.1 data and query architecture

### Separate source identifiers from normalized fields

The first country corrections came from an easy mistake to make when looking
at a short code by itself. A code that describes where an action happened
uses a different dictionary from one that describes an actor's affiliation.

GDELT's event action geography uses the FIPS country lookup. The two actor
affiliation fields use CAMEO's actor-country dictionary. For example, FIPS
`GB` is Gabon, FIPS `UK` is the United Kingdom, and CAMEO `GBR`
is an actor affiliation. Separating namespaces also fixes `ZA` (Zambia) and
`SF` (South Africa). The original event, geography, and actor fields remain
in `raw_payload`. An absent or placeholder country yields
`missing_country_code`, an unrecognized code yields `unmapped_country_code`,
and a known FIPS code yields a stored country. Coordinates are independently
checked. GDELT geography type 0 has no location, so its coordinate placeholders
are cleared. Type 1 identifies country-level precision, 2 and 5 are
administrative areas, and 3 and 4 are localities. These are source precision
classes. [GDELT event codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf) · [FIPS lookup](https://gdeltproject.org/data/lookups/FIPS.country.txt) · [Actor lookup](https://gdeltproject.org/data/lookups/CAMEO.country.txt)

CAMEO codes stay strings. Validation checks membership in the pinned
taxonomy, so `010` and `0211` keep their leading zeros. GDELT's event label
file appends `106` to the `1056` description. The reference loader repairs
that line using the CAMEO manual. Input validation also rejects nonfinite
numerics, out-of-range Goldstein values, oversized event IDs, and timestamps
whose digit counts differ from the source format. Labels can help explain
records. GNM's broad categories are still heuristic and the original CAMEO
classification and source link provide important context. [Event-code lookup](https://gdeltproject.org/data/lookups/CAMEO.eventcodes.txt) · [CAMEO verb codebook](https://eventdata.parusanalytics.com/cameo.dir/Cameo.0.10b2.pdf)

### Use the least expensive representation that answers the question

For a full day, the dashboard can add 24 saved hourly counts. A window
starting at 03:30 still needs the individual records from 03:30 to 04:00.
Keeping both forms lets PostgreSQL answer each part at the right resolution.

A single aggregation of grouped counts supplies the summary, country totals,
category totals, and UTC time series. Complete hours use
`event_hourly_counts`. At most two partial hours read raw detail through the
existing event-time or country-time indexes. A filter contained in a single
hour reads detail once. The analytics and history endpoints each use a read-only
repeatable-read transaction to keep their own queries consistent. Coverage runs
as a separate query over retained event detail. The country selector uses a small reference response,
independent of map and analytics queries.

Statement-level normalized-row triggers apply grouped deltas in the same
transaction as each batch. Inserts update both live and historical totals.
Actual edits update both, and retention deletes subtract from live counts
while preserving archival counts. The existing raw dedupe constraint prevents
duplicate trigger increments. Checkpoint completion records historical
coverage separately so a known zero survives raw expiry. Before the upgrade,
already-expired checkpoints cannot establish historical coverage.

Historical counts are kept for 90 days, and the normal 17-day raw retention is
unchanged. A deliberately configured raw window longer than 90 days may keep
the corresponding live aggregate row until raw removal. Old checkpoint
metadata stays available to prevent reprocessing an expired export. The map
uses the retained latitude and longitude pair and chooses a grid small enough for
the requested extent while keeping the maximum cell count bounded. With
`west > east` the viewport crosses the antimeridian. Countries can be chosen
directly from available map boundaries or from the FIPS catalogue. The
viewport map scans matching raw rows, using a partial time index that includes
latitude and longitude where both coordinates exist. The world grid has
90 × 180 possible two-degree cells. Smaller extents use finer grids at
one, one half, or one quarter degree within a bounded response size.
Each occupied cell contributes to the viewport total. The compatibility response from
`/analytics` still offers its original two-degree grid when requested. PostGIS supplies the
stored geography points and spatial index. The grid queries use numeric bounds
and group coordinates with ordinary latitude and longitude arithmetic.

### Compare equal periods and gate the score on coverage

The two comparisons use successive non-overlapping 24-hour or seven-day
periods ending at the latest whole UTC hour at or before the selected end.
The archive is indexed by the dashboard's event record timestamp.
Checkpoint coverage comes from the 15-minute export clock. A fully observed
window can contain zero matching events. A window with an absent or failed
export has partial coverage. Its observed count remains visible, while the
change is unavailable. The absolute difference is current minus previous.
Percentage change divides that difference by the previous count. Starting in
v1.2 it requires at least 20 records in the previous period. The absolute change
still appears for fully observed periods below that threshold. Each plotted daily value needs 96 complete exports
and a trailing mean requires seven consecutive complete UTC days.

For example, an increase from two to four records across two complete days
shows a change of +2 without a percentage. If either day is missing an export,
the observed counts remain visible and the +2 is withheld as well.

For the latest complete 24-hour window, sample the previous 12 weekly
windows ending at the same UTC weekday and hour. Require eight fully covered
periods and a median of at least 20. Weekly matches control for day-of-week
and time-of-day reporting patterns. The median resists isolated extreme
days. The median absolute deviation is the median distance from that
median. The scale is the larger of `1.4826 × MAD` and the square root of
the median. The factor is the inverse of the standard normal's 75th
percentile, which makes scaled MAD consistent for standard deviation under
a normal model. The count-scale
floor prevents a zero or tiny MAD from yielding an unstable score.

As an illustration, take five historical counts of 38, 39, 40, 41, and 42.
The median is 40 and the median distance from it is 1. Replacing 42 with 142
leaves both values unchanged, while the mean rises from 40 to 60 and the
standard deviation grows. This example illustrates the calculation. The
dashboard requires at least eight comparable windows to score a change.

The score is the observed excess divided by that scale. A flag requires a
score of at least 3.5, an excess of at least 20 reports, and a relative
increase of at least 50%. The thresholds are transparent screening rules.
They require operational calibration once genuine comparable history has
accumulated. Expected activity is the baseline median, and the scale is a
description of variability. The published score has no calibrated false-alarm
probability or confidence interval. Media volume can be overdispersed,
serially correlated, and sensitive to the mix of sources. [NIST guidance on modified Z-scores](https://itl.nist.gov/div898/handbook/eda/section3/eda35h.htm)

The dashboard checks one selected country/category combination at a time.
It avoids sparse cross-country rankings and leaves the older spike and
Goldstein summaries available through their existing API routes. The older
spike calculation compared unequal durations and omitted zero-activity days.
The Goldstein score describes an event code's expert-assigned conflict or
cooperation weight. It supports descriptive actor-pair summaries with those
limits in mind.

### When a count rises and a share falls

In the local archive, GDELT coded 6,128 records with a UK location on December 2, 2026, and 6,258 on December 3. That’s 130 more records. But the worldwide total grew faster, from 112,725 to 116,455. The UK went from 5.44% of the records to 5.37%. The change was about −0.06 percentage points, calculated before rounding either share. [Local v1.4 check](V1.4_VALIDATION.md)

The two numbers answer different questions. The count tells you how much coverage the collection picked up for that place. The share tells you how much of the collection it accounted for. In the v1.4 comparison, each period uses its own denominator.

$$
\text{change in percentage points} =
100\left(\frac{\text{current country count}}{\text{current worldwide count}}
- \frac{\text{previous country count}}{\text{previous worldwide count}}\right)
$$

Choosing a category narrows both counts in each fraction. Choosing a country narrows the display while keeping the worldwide denominator, including records without a mapped country. The query groups the hourly counts by country code in the same database snapshot as the comparison. It skips incomplete windows and respects the category revision boundary. Each worldwide total needs at least 20 records, and a country needs 20 in at least one period. This lets a country go from zero to 20 without dividing by zero. The cutoff limits very small groups. It does not establish statistical significance.

The worldwide view shows up to five countries in order of absolute change in share. A selected country can appear even if it falls outside that list. More reporting on one place can push other shares down. A change in GDELT's mix of sources or repeated records from one article can also move the result.

### Which days still have articles?

The hourly table keeps two counts. A record adds one to both `historical_count` and `live_count`. When the collector removes it during retention cleanup, the historical count stays and the live count drops. Trends uses the first for comparisons and the second to decide where to offer links. An export can expire before the last batch of its records is removed. This explains how an old window can still have links while the overview chart has gaps.

The daily table lets you check the 96 expected quarter-hour exports for each UTC day. A complete day with no matches has a count of zero. On a day with gaps, you can still inspect retained records without treating them as a daily total. Opening a count fixes the time window and keeps the place and category. Links from Trends leave out any earlier headline search so it cannot quietly hide the evidence. Individual category-shift links appear only when every record in the larger period is still retained, while period-level links remain available with a retained count when part of the detail has expired.

## Finding the news coverage behind a change

The Events export includes `SOURCEURL`, the first news reference GDELT
associated with each event, and `DATEADDED`, when GDELT added the event to
its database. GNM has the event label, category, actors, and event location
from the same record. The export does not provide the article title or its
publication timestamp. The link list uses the source hostname, event label,
and dashboard record time with the ingestion fallbacks described above.
The GDELT Mentions dataset could connect additional reporting to event IDs,
but would require its own ingest, storage, and retention. GNM uses the
Events fields it already collects and leaves the article on the publisher's
site. [GDELT 2.0 Events and Mentions codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf)

The coverage query takes the latest 20,000 matching retained records in
timestamp and ID order, then looks up each raw payload by its primary key.
That keeps URL lookup work bounded as the retained raw table grows. The query
keeps ordinary HTTP(S) URLs with a public-style hostname, omitting credentials,
nonstandard explicit ports, and malformed references. Identical stored URLs
after trimming share a row. The query preserves different parameters,
fragments, paths, and schemes because they can identify different resources.
This leaves some duplicate stories across URL variants and syndicated copies.
Leading sources are lowercased hostnames ranked by distinct URLs in this
slice. The dashboard labels the cap when the slice is truncated. Most recent
uses time and event ID. Varied sources draws from the newest 72 candidate URLs,
brings two links per host into each round, and orders by hour and record detail
within the round. The detail check uses the presence of a valid action code,
two distinct actor names, and known location precision. Exact localization and
many similar records offer little evidence about whether an article supports
the coded event, so neither receives a special boost. A source filter uses
recent order. Both views show the latest matching record for each link and use
the same input counts. The API event list still exposes individual records.

The v1.4 source table compares each hostname's share of distinct URLs with its share of records that have a link. In the December 24 Brazil sample, one host supplied 16 of 59 links (27.1%) and accounted for 76 of 241 linked records (31.5%). A link that appears in five records counts once in the first column and five times in the second. The totals come from the inspected sample before searching headlines or selecting a host. Different hostnames can belong to the same publisher. [Local sample and scope](V1.4_VALIDATION.md)

When both matched periods have full source coverage and consistent category
rules, v1.2 subtracts previous counts from current counts for each category.
These changes sum to the overall
change. Selecting a category change uses the category and exact UTC bounds of
the period with more records. The same filters apply to the map, coverage,
and event list, and the links offer examples to inspect. They cannot identify
what caused the difference. The link sample comes from the raw 17-day window,
so a historical comparison can still be available after the sources have aged
out of the database. The Goldstein actor-pair summary stays in the legacy API
and CLI because weights assigned to event types give limited evidence about
geopolitical tension. GDELT also offers a four-way cooperation and conflict
classification called `QuadClass`. GNM's parser does not retain that field.
Adding a comparable historical series would require extending ingestion and
establishing coverage for the new classification.

```mermaid
flowchart LR
  A["Two equal periods"] --> B{"All expected source updates?"}
  B -->|Yes| C["Count change by category"]
  B -->|Missing updates| D["Show available counts"]
  C --> E["Open original links for either period"]
```

*Simplified comparison flow. URLs come from retained event detail, while counts come from hourly history.*

### Recategorizing retained history

Revision `0012_category_quality` applies the same v1.2 rules to retained rows
that new ingestion uses. Updates pass through the existing rollup triggers,
which move the affected counts between categories in the same transaction. The
migration keeps earlier category values for changed rows until their detail
expires. It records the latest archive hour with counts beyond the available
detail. Category comparisons and the weekly category baseline use only hours
after that point. Earlier category counts are retained with their original
definitions, and totals across all categories remain usable.

The parser preserves `ActionGeo_Type` and both CAMEO actor-country fields for
new exports. The backfill script stores old fields in a small table beside the
original payload. It requires the completed export slot, unambiguous global
event ID, and matching original date, action code, country code, and URL. A
missing archive or different row leaves that context unknown. The original
payload stays intact. If verified type `0` conflicts with stored map coordinates,
the normalized coordinates and geolocated count are corrected together.
[Backfill and rollback rehearsal](V1.2_QUALITY_VALIDATION.md#migration-recovery-and-archive-limits)

## Page titles and worldwide map queries in v1.3

When a CAMEO action like “Make a visit” is all a card has, the reader still
has to open the link to learn what it is about. The optional article worker
adds page titles from the GDELT Global Knowledge Graph. The two feeds meet at
the exact source URL, so several coded records can share one title.

```mermaid
flowchart LR
    E[Events ZIP] --> P[Python Events collector]
    P --> R[(PostgreSQL event records)]
    G[GKG ZIP] --> W[Optional Python title worker]
    R -->|Completed slots and retained URLs| W
    W --> T[(PostgreSQL article titles)]
    R --> A[FastAPI coverage query]
    T -->|Exact source URL| A
    A --> B[Dashboard cards]
```

![Shared v1.3 through v1.5 deployment with a separate headline worker](architecture-v13.svg)

The headline worker runs from the same backend image as the API and scheduler. It can be stopped without taking down the rest of the application. This is why I kept enrichment separate: collecting event records is essential, but titles are supplementary metadata.

The worker reads completed Events slots and matches exact trimmed URLs from
an hour before through 15 minutes after the GKG slot. In automatic mode it
starts with slots at least 30 minutes old. A title keeps its metadata source
slot and optional language tag. A late file can retry without changing the
Events checkpoint, and missing titles leave the source link available. Before
removing old metadata, cleanup checks whether that exact URL still belongs
to a retained raw record. The stored hash narrows the lookup and the full
URL resolves the identity. [Feed experiments](V1.3_FEED_RESEARCH.md) · [Worker and recovery notes](DEPLOYMENT.md#v13-enrichment-and-recovery)

Coverage first selects the newest 20,000 event records for the active window
and filters, then groups exact source URLs. Search checks titles in that
sample and any selected publisher domain. PostgreSQL's `simple` text
configuration turns a title into searchable words. Saving that text vector
means the database can reuse it for every search. The result count covers
the inspected sample, and visitors can browse up to six pages of 12 links.
The card renders the title as plain text and shows the latest matching
GDELT record time.

For an unfiltered, two-degree worldwide view, `event_world_cells` stores event counts and exact coordinate sums by UTC hour and cell. A statement trigger applies the same changes as inserts, edits, and retention deletes. The viewport combines whole-hour cells with raw points from the at-most-two partial edge hours. Coordinate sums divided by counts preserve the original point centroid. Country or category filters, smaller or crossing viewports, and sub-hour requests use the existing point query. The compatibility analytics map retains its documented 500-cell cap and omitted count. The standalone worldwide viewport continues to return every occupied cell. [Local equivalence checks](V1.3_VALIDATION.md)


The Linux rehearsal helped connect the query design to the resource limits. On the same 272,815-point local window, the old grouping took 519 ms and the hourly-cell query took 25 ms, returning the same 2,041 cells. Those timings cover the direct SQL comparison. [Measured workload and limits](V1.3_LINUX_VALIDATION.md#real-feed-resource-and-query-checks)

The country profile needs a different set of fields. Its locations and publisher hosts both came from raw records, so a seven-day US query reached back into the raw table more than 185,000 times even when the caller left out sources. Revision `0016_country_profile` stores a small projection keyed by event identity. An index on country and event time finds the records for the window. PostgreSQL keeps the projection current within the ingestion transaction and removes expired rows through the foreign key. The API can read the projection under the same restricted role. The window, category filter, grouping, and ranking remain those of the original query. [Country-profile execution plans and timings](V1.3_PRODUCTION_VALIDATION.md#seven-day-country-profiles)

## Reading the headlines together

I wanted a way to notice when the same headline turned up on several sites without losing the links. Three different counts come up in the process.

1. PostgreSQL takes up to 20,000 recent records **after** the filters. Several can point to one URL.
2. It groups identical trimmed URLs and takes the newest 240 with a GKG title. The time belongs to the latest matching record for each URL. A title can arrive late or change as a publisher updates a page.
3. The browser checks each URL and compares the available headlines. It ignores case, normalizes Unicode and handles a few specific publisher labels and prefixes. It preserves word order, numbers, questions and negations. A short, generic title usually has too little information. The [matching code](../frontend/src/storyAnalysis.ts) shows the exact rules.

**Across sites** starts with the newest eligible title. A group needs the same normalized words on at least two hostnames, with at most 30 minutes between the earliest and latest record times. A link at 12:00 and another at 12:30 can match. A third at 13:00 can’t extend that group through the middle link. A hostname counts once after lowercasing and dropping an initial `www.`. Groups with more hosts appear first. The time list shows when the records appeared, so it can’t establish who broke a story.

**Source mix** gives every usable URL one vote. If a site has $n_i$ of the $N$ links, its share is $p_i = n_i/N$. A simple measure of concentration is the sum of squared shares. Taking its reciprocal gives the effective number of equally represented sites, $1/\sum_i p_i^2$. For 15 links from one site and five from a second, that works out to $1/(0.75^2+0.25^2)=1.6$. Ten links each would give 2. I show the counts alone below 20 links. That cutoff is a display choice. It doesn’t make this a random sample, identify common owners or estimate the number of independent accounts.

**The share sentence** reads the first eligible change from the existing Trends comparison. It uses the same worldwide denominators, coverage checks and time boundaries. The coverage link fixes that period and country in the URL. There’s no text generation, model subscription or extra history query.

The [validation notes](V1.5_VALIDATION.md) show what happened on six days of retained data. [API shape](API_REFERENCE.md#headline-sample)

## Map layers and lazy loading in v1.5.1

The **Night Ops** map (v1.5.1) uses a multi-layer stack to keep the data visible without losing the geographic context. Instead of a single flat image, it builds the view from the bottom up.

![Night Ops map layer stack showing ocean, countries, cells, and labels](map-layers-v151.svg)

- **Ocean and Graticule**: A dark slate base with coordinate lines (30° global, 10° on zoom, zIndex 390).
- **Country Polygons**: Interactive shapes with slate fills or choropleth coloring (zIndex 400).
- **Density Cells**: Translucent canvas squares with a subtle stroke (zIndex 420).
- **Borders and Coastlines**: A non-interactive pane drawn *above* the density cells to keep land shapes recognizable (zIndex 440), with a highlight outline pane for hover and selection (zIndex 450).
- **Labels**: Land-interior uppercase labels that use the longest interior chord for placement (zIndex 460).

To keep the initial dashboard fast, I use a **lazy 1:50m atlas**. The site initially loads only the 107 KB world-atlas (1:110m). When someone zooms past 2.0 or clicks a "Zoom to" region button, the frontend dynamically imports the 756 KB 1:50m detail.

## Pruning metadata at scale

As the `article_metadata` table grew toward half a million rows, the `prune_titles` task in the headline worker started hitting an 8-second timeout on Azure. The database was walking the entire raw events table backwards to find the latest export time for each URL.

![Before and after diagram of the pruning optimization](title-pruning-v151.svg)

The fix in v1.5.1 uses a two-step lookup and a bounded `DELETE` (LIMIT 1,000). To ensure it hits the `idx_raw_source_url_key` index, the worker explicitly runs `SET LOCAL enable_seqscan = off` before the query. On the live Azure B1ms database, this dropped the execution time from an 8,000 ms timeout to 566 ms. [v1.5.1 validation](V1.5.1_VALIDATION.md)

## v2.0.0 local candidate additions

The `v2.0.0` release builds on the existing database, worker, and API boundaries without adding a new container or external download job. [Validation notes](V2_VALIDATION.md)

One distinction shapes every addition in this section:

> **GDELT Events tells us *what happened and where*, while GKG (Global Knowledge Graph) tells us *what the news is talking about and how it's being reported*.**

The Events export is what the pipeline has always been built on: automated actor–action–location coding plus a source link, which is what the map cells, country totals, Trends comparisons and coverage lists query. GKG is GDELT's companion dataset. Instead of coding an event, it reads the article and describes the document — a page title, enhanced theme tags, persons and organizations, and a tone score. Through `v1.5.3` this project kept only the title and language columns of that file. `v2.0.0` reads two more of them, and adds the coverage ratios that keep Events record counts from being read as a measure of how widely something was reported. The two answers stay separate on purpose: Events coding and GKG text fields are both automated, and neither verifies an event. [Events codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf) · [GKG 2.1 codebook](https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf)

### Reusing the GKG archive for tone and themes

GKG adds information about the article itself: its topics and the balance of positive and negative language. the headline worker already downloads and decompresses the English GKG ZIP archive every 15 minutes (about 4.6–6.3 MB compressed, 14–19 MB expanded) just to extract `<PAGE_TITLE>` and `srclc`, so the extra fields cost 0 download bytes. In `v2.0.0`, [`src/domain/gkg_context.py`](../src/domain/gkg_context.py) reads two extra columns from the same row when a URL matches:

- **Document tone (`gkg_tone`)** comes from the first comma-separated component of column 16 (zero-based index 15). It ranges from −100 to +100 and measures the balance of positive and negative vocabulary across the article—not how severe a coded event was. Fields over 256 bytes, rows without exactly 6 commas, or out-of-range values return `null`.
- **Theme flags (`gkg_theme_mask`)** come from column 9 (zero-based index 8), stored as a two-byte `smallint` bitmask covering 12 fixed topics. On the local archive sample, matching only `NATURAL_DISASTER` missed specific tags like `NATURAL_DISASTER_FLOOD`, while matching the whole prefix would have let ambiguous tags like `NATURAL_DISASTER_ICE` slip through. The mapping explicitly admits ten specific hazard variants alongside the parent tag. Missing or oversized (`> 65,536` bytes) fields return `null`; a readable field with no selected tags returns `[]`. The API returns up to four labels in fixed display order without implying frequency or confidence.

Revision [`0017_gkg_context`](../migrations/versions/0017_gkg_context.py) adds nullable `gkg_slot`, `gkg_tone`, and `gkg_theme_mask` columns to `article_metadata` with `NOT VALID` range checks (`-100..100` and `0..4095`). That skips scanning existing rows on upgrade while checking every new write. On the 14-archive local sample (`61,672,809` compressed bytes), 2,995 of 3,005 URL-slot pairs matched a title and usable tone, 2,951 had readable enhanced themes, 2,323 had at least one selected theme, and 107 matched the natural-disaster mapping. The API checks `m.gkg_slot = m.metadata_slot` before exposing context fields so an older worker updating a title during a rollback cannot pair it with stale context. The only measurable cost was parsing time: three passes over the same 14 archives ran 1.55, 1.33 and 1.57 seconds with the extractors replaced by no-ops versus 1.64, 1.46 and 1.64 seconds with them enabled, roughly 0.07–0.13 seconds extra for all fourteen files. [Full replay and script](V2_GKG.md)

### Separating link duplication from outlet breadth

To understand a rise in reporting volume, it helps to distinguish repeated records from distinct links and source hostnames. One article URL can generate several GDELT event records. In `v2.0.0`, [`coverage_queries.py`](../src/ingestion/coverage_queries.py) returns two pre-filter pool ratios on both `/coverage` and `/briefing`:

- `distinct_hosts`: count of distinct lowercased hostnames across valid trimmed URLs in the inspected slice (including the long tail beyond the top eight domains).
- `records_per_url`: `linked_records / unique_urls`, or `null` when `unique_urls` is zero.

Both are computed before headline search, domain filtering, sorting, or pagination so readers can compare link repetition against outlet breadth across the same slice.

### Short-window comparisons and shared reporting

Daily and weekly totals can hide short bursts of reporting. Country totals also cannot show which countries appear together in the same article. These two features address those questions.

[`history_queries.py`](../src/ingestion/history_queries.py) adds `short_windows` (`3` and `6` hours) to `GET /history`. Each anchor reads two adjacent 3-hour blocks in a single SQL query (28 blocks across today, yesterday, and 12 prior weeks—84 hours of hourly summaries). Three-hour windows require 12 complete exports; six-hour windows require 24. Both reuse the same coverage gates, percentage-change floor (`>= 20` previous records), category-revision boundary, and weekly MAD score thresholds (`>= 8` complete compatible weeks, median `>= 20`, score `>= 3.5`, excess `>= 20`, and `>= 50%` rise). Because the 3h and 6h windows overlap, two flags can reflect the same surge, and the score remains descriptive without a calibrated false-alarm rate.

[`shared_reporting.py`](../src/ingestion/shared_reporting.py) powers `GET /shared-reporting` and the map's `Shared URLs` overlay ([`MapEvidence.tsx`](../frontend/src/MapEvidence.tsx)). It inspects the newest **5,000** worldwide records for the selected time window and category (probing 5,001 to flag `truncated`), groups valid trimmed URLs by mapped FIPS event-location codes, drops URLs spanning more than **6** mapped countries (`broad_urls`), and applies any `country` filter *after* forming unordered pairs so the partner country is never discarded. Lines split across the antimeridian and connect country labels—never travel routes or political relationships.

On the December 31, 2026 local PostgreSQL restore (1,507,621 retained rows, parallel gather disabled), China's 6 hours ending December 30 at 20:00 UTC rose from 751 to 869 coded records while distinct hostnames fell from 167 to 156—showing why record counts and outlet counts belong side by side. The same restore also showed the guard doing its job: only 5 comparable same-weekday weeks are available there, against the 8 the score requires, so weekly anomaly scores stay withheld rather than computed on too little history. Extra `short_windows` SQL medians ranged from 0.222 ms (China) to 4.601 ms (worldwide), and `shared_reporting` SQL medians ranged from 4.059 ms (24h cyber) to 39.496 ms (7d US politics) with zero temp-disk spills. [SQL verification and timings](V2_SIGNALS.md)

### Host-pickup timelines and boilerplate guards

The timeline distinguishes new source hostnames from additional links on a hostname already seen. The grouping rules also exclude repeated website templates from cross-site evidence without removing the original links.

In the **Latest Batch Feed** ([`Briefing.tsx`](../frontend/src/Briefing.tsx), [`storyAnalysis.ts`](../frontend/src/storyAnalysis.ts)), each `Across sites` group keeps the strict normalized headline key and 30-minute window, and adds an inline SVG step track (`StoryGrowthTrack`) plus an expandable chronological rail (`oldest -> newest`). Solid cyan markers denote a **first-seen hostname** and hollow amber markers denote an **extra URL from an already-seen hostname**, while tied timestamps say `Simultaneous batch` rather than implying a timed sequence.

Before cross-site grouping, two non-destructive guards strip repetitive single-host templates from grouped evidence only: `single_host_cross_category` (`>= 2` URLs from one host sharing a key across `>= 2` distinct non-empty GDELT categories) and `single_host_directory_template` (`>= 2` URLs from one host carrying `>= 4` generic section terms such as `news`, `weather`, `traffic`, `sports`, `updates`). Every original link stays visible in `Latest` and `Source mix` (with a quiet `template` badge), and `Across sites` discloses excluded templates with links to the originals. Replayed on the frozen `v1.3` holdout ([`V1.3_RELATED_FOLLOWUP_PAIRS.json`](V1.3_RELATED_FOLLOWUP_PAIRS.json)), `analyzeStories()` kept 100% definite precision (`6/0/22/13`, F1 `0.48`) and flagged the WHMI station boilerplate pair `0e9bb34a774a` even when mirrored by a second host. [Full evaluation](V2_STORIES.md)

### Expanded World Window observations

The observation section in earlier releases showed Earth imagery from three static NASA photos bundled in the frontend (`frontend/src/photos/*.jpg`, removed in this release) that never updated. Live imagery now comes from the same defensive fetch pattern the other observation feeds already used, at $0 extra and with no embedded players.

[`src/api/observations.py`](../src/api/observations.py) keeps all upstream fetches server-side, fixed-URL, redirect-free, identity-encoded, raw-wire-byte-capped, and bounded by a 12-second refresh deadline with stale-if-error fallback and cold HTTP `503` + `Retry-After`. Alongside NOAA airport weather, USGS M4.5+ earthquakes, and NASA EPIC, `v2.0.0` adds NASA EONET v3 open events (also available as a map overlay), US NWS active severe/extreme immediate alerts, Launch Library 2 upcoming targets (900s failure cooldown to respect the 15 req/hr anonymous quota), and NOAA/CIRA GOES-19 (East) / GOES-18 (West) 678×678 GeoColor frames pinned by a 20-character SHA-256 `?v=` token so file requests never refetch. [`PhotoReports.tsx`](../frontend/src/PhotoReports.tsx) presents them in the **World Window** panel next to external "Watch at the source" links, strictly independent of GDELT news filters. A cached, pinned satellite frame costs about the same as a bundled JPEG, and none of these feeds contributes to a news count: an EONET marker or an NWS alert is not evidence for or against a GDELT record.

### Related-coverage research kept out of v2.0.0 (Phase 3)

Phase 3 asks how to suggest related links: PostgreSQL `pg_trgm` candidate retrieval, cluster-level grouping, and an offline-trained mismatch score. It is documented in [Phase 3 research plan](V2_PHASE3.md) and is **not** part of this release — no `pg_trgm` index, no ML scoring, and no clustering shipped in `v2.0.0`.

I tested the approach offline before deciding whether to include it in the dashboard. Against the frozen, independently labeled v1.3 pair corpus (99 pairs; 41 definite holdout pairs), a stdlib-only logistic model written from scratch — exported as 558 bytes of JSON, about 4 µs per pair to score, 0.7 MB peak Python memory — reached F1 `0.973` and Brier `0.050`, against F1 `0.733` and Brier `0.195` for the frozen `token_tfidf >= 0.80` baseline. Its largest single weight is negative `same_host` (−1.114), which behaves like a softer version of the shipped boilerplate guard.

Three reasons keep it offline: the holdout is small (41 definite pairs, wide bootstrap intervals) and this was its second use, so it is no longer an untouched test set; the negative host weight rests on very few same-host labels and may encode the one confirmed WHMI case; and a pairwise corpus, where each URL is eligible for at most one reviewed pair, cannot test the failure clustering actually risks — a bridge article transitively merging two separate stories. The next step is fresh untouched windows and cluster-level labels, not another evaluation on the 2026 sample. [Phase 3 plan](V2_PHASE3.md) · [v2.0 opportunities](V2.0_OPPORTUNITIES.md)

