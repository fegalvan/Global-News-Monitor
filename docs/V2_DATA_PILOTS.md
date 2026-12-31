# What the v2.0 data candidates actually deliver

*Research note, December 31, 2026. Nothing here is implemented or deployed. It tests two claims from [v2.0 Opportunities](V2.0_OPPORTUNITIES.md) — that GDELT Mentions is worth a worker, and that a NASA FIRMS overlay is "Medium" feasibility — plus the hourly actor-pair rollup, using one bounded read of live public files. No database, no Azure resource, no new account, no credential, and no cost was involved.*

## Why I ran this again

The Mentions row in the roadmap came from the [v1.3 feed sample](V1.3_FEED_RESEARCH.md), which looked at six same-slot files and concluded that the real value would be "later-slot mention pickup". That value was never measured. The FIRMS row was written from provider documentation without any probe. Both are the kind of estimate that quietly becomes a plan, so I measured what a small budget allowed: five 45-minute groups of consecutive official GDELT slots on December 31, and key-free probes of the NASA endpoints.

The pilot script is [scripts/v2_mentions_pilot.py](../scripts/v2_mentions_pilot.py). It downloads from the same official GCS directory the production collector already uses, allow-lists three literal filename suffixes, refuses redirects, caps each archive at 24 MiB on the wire and 96 MiB expanded, caps each row at 1 MiB, gives each download 90 seconds, pauses 2 seconds between requests, and refuses a plan above 18 requests. It writes one JSON result file into the ignored `downloads/v20-pilot/` directory and never opens a database connection.

## The sample

Five groups of three consecutive 15-minute slots: four groups covering 20:30–22:00 UTC and two covering 06:00–07:30 UTC (21:15 and 21:30 each appear in two groups, so per-slot numbers below are reported per measured slot, not deduplicated across a whole day). 24 Events archives, 24 Mentions archives, 3 GKG archives. All 51 requests returned HTTP 200.

| File | Compressed, per archive | Expanded | Rows | Download + parse |
| --- | ---: | ---: | ---: | ---: |
| Events `.export.CSV.zip` | 31,499 – 59,020 B (mean 50,107) | 197 – 435 KB (mean 338 KB) | 492 – 1,064 (mean 832) | 0.03 – 0.21 s |
| Mentions `.mentions.CSV.zip` | 49,112 – 84,513 B (mean 74,148) | 339 – 505 KB (mean 466 KB) | 1,546 – 2,442 (mean 2,210) | 0.04 – 0.46 s |
| GKG `.gkg.csv.zip` | 3.70 – 4.08 MB (mean 3.83 MB) | 11.3 – 12.6 MB | 835 – 959 | 1.05 – 3.77 s |

At 96 slots per day that is roughly **7.1 MB/day of Mentions transfer** (0.21 GB over 30 days) against the **4.8 MB/day** of Events the collector already reads and the ~368 MB/day of GKG the title worker already reads. Mentions is under 2% of the inbound bytes the pipeline handles today, and parsing it took less wall time per slot than GKG. Every object's `Last-Modified` header landed 11.1–11.7 minutes before its filename minute, which matches the "filenames run about ten minutes ahead" observation from v1.3.

Two things about the Mentions files themselves: in all 32,120 rows, `MentionType` was `1` (open web) — no broadcast citations, CORE, DICT, JSTOR, or TV closed-caption rows. `InRawText` split close to half and half (16,076 of 32,120 rows were `1`), and not one row carried a `MentionDocTranslationInfo` source-language tag. Confidence ranged 10–100 with a median near 20–60 depending on slot. So a first implementation would be parsing web links, and roughly half of them come from a sentence GDELT had to restructure to extract.

## Same-slot gain: real but small

Events stores one `SOURCEURL` per record. Across the 24 measured slots every Events ID in a file appeared in that same slot's Mentions file, and I counted how many of those IDs were also mentioned from a *different* URL in the same slot.

| Measure (24 measured slots) | Value |
| --- | ---: |
| Events IDs joined to same-slot Mentions | 3,987 |
| Events IDs with at least one extra URL in the same slot | 235 (5.9%) |
| Extra URL rows | 275 |
| Rows where the extra URL is at a different hostname | 358 |
| Mention URLs not present in the same slot's Events file | 4,236 |
| Mention hosts not present in the same slot's Events file | 1,114 |

The 5.9% lines up with the v1.3 finding (283 of 6,614 IDs, 4.3%). The interesting number is the last two rows: Mentions carries about 216 URLs per slot that the same slot's Events file never lists — but almost all of those belong to events GNM's Events stream does not contain at all, which is the next finding.

## Cross-slot pickup: it exists, and it is thin

For each group I took the event IDs first published in the group's first slot ("anchors") and counted Mentions rows for those same IDs in the +15 and +30 minute files.

| Group first slot | +15 min rows | +30 min rows | Anchor IDs touched | New URLs | New hosts | High-confidence rows (`Confidence ≥ 80` and `InRawText = 1`) | High-confidence new URLs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 06:00 | 14 | 18 | 26 | 16 | 11 | 7 | 6 |
| 06:45 | 12 | 3 | 15 | 4 | 3 | 7 | 4 |
| 20:30 | 61 | 34 | 62 | 15 | 7 | 15 | 8 |
| 21:15 | 103 | 108 | 111 | 28 | 18 | 29 | 21 |
| 21:30 | 143 | 93 | 91 | 21 | 17 | 74 | 16 |

Over the whole sample: **589 later-slot mention rows, 132 of them high-confidence, 84 new URLs, 55 of them high-confidence**. Set against each group's own Events link counts (432–509 URLs, 174–234 hosts), the whole-window gain is small: 175 mention URLs and 47 hosts across five groups appear in Mentions for a group event but not in any Events file of that group; 119 of those URLs pass the `Confidence ≥ 80 and InRawText = 1` filter.

So the roadmap's phrasing holds directionally and shrinks in magnitude. A Mentions worker would add a handful of new links per event that is still being reported — typically single-digit new URLs per slot — not a new body of coverage. The new links cluster at a small number of outlets (one regional wire service or a group of locally rebranded wire copies, for example `www.ghanamma.com` appearing three times, or `katv.com` / `kval.com` / `foxreno.com` in the same slot). Distinct hostnames still do not establish independent reporting, which the v1.3 note already said.

## The gain GNM cannot currently see

This is the number that changed my thinking. Of 32,120 Mentions rows, **18,530 (57.7%) reference a `GLOBALEVENTID` that does not appear in any Events file of that group**. Those rows cover 3,991 distinct event IDs and 1,462 distinct URLs that an Events-only pipeline never learns about from that slot, because Events publishes a record once and Mentions keeps re-mentioning it.

The age split explains it. Comparing `EventTimeDate` (when GDELT first recorded the event) with the slot time:

| Event age at mention time | Rows | Share |
| --- | ---: | ---: |
| Under 15 minutes | 12,696 | 39.5% |
| 15–60 minutes | 2,149 | 6.7% |
| 1–24 hours | 17,155 | 53.4% |
| 24 hours – 17 days | 101 | 0.3% |
| Older than 17 days | 19 | 0.1% |

More than half of all mentions are of events at least an hour old. In each measured slot, 1,228–1,493 mention rows pointed at events at least an hour old, carrying 155–305 URLs of which 105–228 were absent from that slot's Events file. That is the honest description of what a Mentions worker buys: **breadth of links on events GNM already retained**, not new events. GDELT's codebook is explicit that Mentions are "recorded irrespective of the date of the original event", and a mention today of an old event can be a recontextualisation rather than new action.

The retention limit is the boundary. `GDELT_RETENTION_DAYS` is 17 ([compose.yaml](../compose.yaml)), and title retention prunes at 17 days ([article_enrichment.py](../src/pipeline/article_enrichment.py)). Only 120 of 32,120 rows in this sample pointed at events outside that window, so a bounded Mentions join would resolve the overwhelming majority of links against records GNM keeps — but the join is only as good as the retained history, and the 17-day cutoff must be published next to any figure built on it.

## GKG already supplies the titles for those extra links

The roadmap implicitly assumed Mentions links would need titles. They do not. In the group where I also read GKG (21:30, 21:45, 22:00), GKG supplied a page title for **all 41** mention URLs that no Events file in that group listed, including all 32 high-confidence ones, and matched 428 of the group's 432 Events URLs. Examples include a Congo cease-fire story carried by `www.dailyadvance.com` and `www.goskagit.com` under different article IDs, and a Zelenskyy New Year address on `www.russiaherald.com`.

That reframes the decision. The title worker already downloads the archive that labels these links. A Mentions worker adds *which* links belong to a retained event; GKG supplies *what the link says*. Neither one alone is a feature, and building Mentions first without a decision about what a link is for would add inbound bytes and rows with no reader-visible output.

## The legacy coverage columns cannot be reused

Events carries `NumMentions`, `NumSources`, `NumArticles`, and `AvgTone`. GNM stores them. My same-slot Mentions counts disagreed with them on **10,157 of 12,185 Events rows (83%)**. For example event `1340516793` reports `NumArticles = 8` and `NumSources = 1`, while its slot's Mentions file contained one distinct URL at one host for it.

This is not a data error. The codebook states these fields describe only "the 15 minute update in which it was first seen", are "included solely for legacy purposes", and that "the new Mentions table should be used instead". Any plan that treats `NumArticles` as a live "articles covering this" number would be reusing a snapshot GDELT itself deprecates, and would produce counts readers cannot trace to a link. If v2.0 wants `records_per_url` and `distinct_hosts`, they must come from the URLs GNM already stores, not from these columns.

## The hourly actor-pair rollup is bigger than the roadmap guessed

I built the proposed `(hour, actor1_country, actor2_country, root category)` aggregate from the same Events files.

| Measure | Value |
| --- | ---: |
| Events rows with **both** actor country codes | 3,058 of 12,185 (25.1%) |
| Distinct directed country pairs per 45-minute group | 146 – 200 |
| Distinct pair + root-category combinations per group | 234 – 328 |
| Distinct pairs inside a single measured hour | 40 – 179 |
| Pair + root combinations reaching `count ≥ 5` | 24 – 42 per group |
| Pair + root combinations reaching `count ≥ 20` | 1 – 3 per group |

The roadmap sized this at "tens of thousands of rows/month". Scaling the measured combination rate (mean 292 per 45 minutes, so roughly 310–440 per hour) across 730 hours gives **roughly 230,000–320,000 rows/month** at pair-plus-category grain. That is an illustration from 3.75 measured hours on one day, not a measured month, and a month has weekend and news-cycle structure this sample does not. It is enough to say the estimate needs remeasuring before anyone commits storage to it.

Two caveats matter more than the row count. Three quarters of Events rows have at least one blank actor country code — the codebook warns this is common in complex or single-actor situations and in conflict zones, where both codes are often blank. And the `count ≥ 20` guard is very selective at this grain: 1–3 combinations per 45 minutes pass it, and the ones that do concentrate on a handful of pairs (`USA–USA` across several root categories, `CUB–CUB`, `AZE–AZE`, `CUB–USA`, `DEU–UKR`, `IDN–IDN`). A guard tuned this high would draw a graph of a few bilateral relationships and label the rest as invisible. Keep the guard, but measure the monthly count distribution before choosing its value, and never present a suppressed pair as a zero.

## NASA FIRMS: still $0, still not simple

I did not register a MAP_KEY, because that needs an email address and a new account, which is an owner decision. I probed only key-free public endpoints to find out what a real integration would have to clear.

**What I measured.** Every data endpoint rejected a key-free request: `/api/area/csv/VIIRS_NOAA20_NRT/-18,5,35,60/1` returned HTTP 400 with `Invalid MAP_KEY.` and also reported the source, area and day-range strings it expects; the same URL shape on `/api/area/geojson/...` returned HTTP 401 and redirected me to an Earthdata login page. `/api/countries/?format=html` and `/api/fire_statistics/` returned HTTP 400 `Invalid API call.` — and the FIRMS API index page itself marks the `countries` feature "currently not available". Guesses at direct country-archive CSV paths under `/data/` all returned 404. `/api/missing_data/csv/all` returned 400.

**The one key-free path that worked** was the mapserver's capability request: `/mapserver/wfs/Europe/YourMapKey/?SERVICE=WFS&REQUEST=GetCapabilities&VERSION=2.0.0` returned HTTP 200 with 25,438 bytes listing ten regional layers (`fires_modis_24hrs`, `fires_noaa20_24hrs`, `fires_noaa21_24hrs`, `fires_landsat_24hrs`, plus 7-day variants) bounded to Europe (−26, 34 to 35, 82). The matching `GetFeature` request returned HTTP 403 `Exceeding allowed transaction limit.` — the placeholder key is checked, not ignored. My guessed FIRMS WMS path (`/mapserver/wms/1.3.0?...`) returned `Invalid service.` on every variation I tried, so I have not found the working WMS endpoint and am not claiming one exists at that path.

**Why this is "Medium" rather than "High".** The Area API caps `DAY_RANGE` at 1–5 and accepts a bounding box or the literal `world`. The mapserver regional layers come pre-binned server-side into 24-hour and 7-day windows, which is the shape I would want: the aggregation happens at NASA, not on the 841 MiB VM, and no raw hotspot rows enter Postgres. But a keyed request still counts against the published limit — FIRMS states "MAP_KEY limit is 5000 transactions / 10-minute interval. Larger transactions may count as multiple requests (ex. requesting 7 days)" — so a naive 15-minute refresh of several regions and sensors is a poor fit and a slower cadence, TTL cache and stale fallback are mandatory, in the same defensive pattern `src/api/observations.py` already uses.

**Data- currency caveats I confirmed from the provider.** The archive download page lists VIIRS S-NPP 375 m coverage as **20 January 2012 – 2 November 2026**, so a candidate should target NOAA-20 (April 2018 – present) or NOAA-21 (March 2023 – present), not the S-NPP layers that most older examples use. It also states that Near Real-Time data are replaced with standard science-quality data "with approximately a 5 month lag", so a NRT-derived overlay is provisional by construction and must be labelled with its processing level and date.

**Rights.** FIRMS sits under NASA LANCE/ESDIS open data. Earthdata's data-use guidance says NASA ESDIS content "is generally not copyrighted" and may be used for educational or informational purposes including webpages, that attribution should cite the source, and that no NASA endorsement should be implied or suggested. LANCE provides data with an "as is" disclaimer. Attribution wording and a link belong in the UI, which matches how GKG titles are already handled.

**A cheaper alternative I did verify.** NASA EONET v3 needs no key and no account: `/api/v3/events?status=open&limit=2`, `/api/v3/events?status=open&categories=wildfire&limit=1&days=30` and `/api/v3/categories` all returned HTTP 200 JSON in a few hundred to a few thousand bytes. `/api/v3/categories/wildfire` returned HTTP 500 and `/api/v3/geojson?...` returned 404, so the category- and GeoJSON-specific routes need their own check before use. EONET supplies coarse, curated, point-event hazard records — hundreds of features, not tens of thousands of hotspots — which is a much better match to this VM and to a reader-facing map. A probe of GIBS WMTS for a basemap (`/wmts/epsg4326/best/WorldImagery/default/2026-12-30/250m/1/1.png`) failed with `LAYER does not exist`, so any basemap work must start from that service's own GetCapabilities rather than a remembered layer name. GNM's current map is its own rendering and does not depend on a third-party tile service.

## How this fits the machine

- Mentions at the measured mean is 7.1 MB/day inbound and 45 MB/day decompressed, read sequentially and discarded — under 2% of the GKG traffic already accepted, and about 0.2 GB over 30 days. Azure inbound transfer is free, so the cost stays $0.
- If a worker stored only per-event rollups (distinct URL and host counts, plus a small allowlist of Mentions-only links for retained events), the measured extra volume is on the order of 23–54 URLs per 45-minute group for group-known events — a few hundred rows a day. That is trivial against 32 GiB. Storing raw mention rows (2,210 per slot, ~13.2 GB expanded per day before any retention) would be a different decision and is not what this evidence supports.
- CPU: 0.04–0.46 s per Mentions archive including network, on the same order as today's Events read and far below the 1–4 s GKG read.
- Nothing here changes the map-latency or `statement_timeout` findings in the [production health audit](2026-12-02_PRODUCTION_HEALTH_AUDIT.md). Any new rollup still needs bounded SQL.

## What is still unknown

1. **Longer horizons.** I measured +15 and +30 minutes only, because three slots is the smallest window showing both. The claim that pickup is where the value lives has not been tested at 1, 3, 6 or 12 hours, which is exactly the 1–6 hour window the developing-story idea wants.
2. **Time-of-day and weekday structure.** Five groups on one day cannot separate a quiet overnight slot from a busy one. The two morning groups showed much weaker pickup than the evening groups, which may be news cycle, may be the holiday, or may be noise.
3. **Non-English coverage.** Not one sampled row carried a translation tag, so I have measured nothing about multilingual pickup, where Mentions could plausibly differ most.
4. **Actor-pair monthly grain.** The row-count estimate needs a real month, and the `count ≥ 20` guard needs the actual distribution before it is set.
5. **FIRMS with a real key.** Transaction cost per request for a region and a day range, response sizes, and hourly availability are all unmeasured until an owner approves registering a MAP_KEY. The 403 on `GetFeature` proves the gate exists, not what lies behind it.
6. **Whether either feature earns a UI slot.** A Mentions join that adds single-digit links per event, whose titles GKG already supplies, must be judged against what a reader can actually use — the same standard that made the v1.3 "Related links" drawer research-gated.

## Reproduce the observations

From the repository root, in a working Python environment (the checked-in `.venv` was broken during this research; system Python 3.15.3 with `requests` was used):

```powershell
python scripts/v2_mentions_pilot.py --slots 3 --groups 1 --dry-run --output downloads/v20-pilot/plan.json
python scripts/v2_mentions_pilot.py --slots 3 --groups 1 --output downloads/v20-pilot/mentions-cross-slot-3slot.json
python scripts/v2_mentions_pilot.py --slots 3 --groups 2 --output downloads/v20-pilot/mentions-cross-slot-6slot.json
python scripts/v2_mentions_pilot.py --slots 3 --groups 2 --start 20261231060000 --output downloads/v20-pilot/mentions-cross-slot-morning.json
python scripts/v2_mentions_pilot.py --slots 3 --groups 1 --gkg --output downloads/v20-pilot/mentions-gkg-3slot.json
```

Each run prints one JSON line with its budget. The recorded budgets were 6 requests / 399,287 wire bytes / 2.54 MB expanded; 12 requests / 794,032 B / 5.05 MB; 12 requests / 641,298 B / 4.41 MB; and 9 requests / 11,850,637 B / 37.6 MB with `--gkg`. `--start` selects a fixed group instead of the newest completed one, so a run is repeatable against the same files. Results live in the ignored `downloads/v20-pilot/` directory and record every slot, HTTP status, byte count, row count, `Last-Modified` header, and all the counts quoted above. The FIRMS, EONET and GIBS probes were single HTTP GETs against the documented public endpoints, listed inline above.

## Sources

- [GDELT Events and Mentions codebook V2.0](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf) — Mentions column meanings, `MentionType` values, the `Confidence` scale, and the "legacy purposes / use the Mentions table instead" notes on `NumMentions`, `NumSources`, `NumArticles` and `AvgTone`.
- [GDELT 2.0 public archive](https://storage.googleapis.com/data.gdeltproject.org/gdeltv2/lastupdate.txt) and [GDELT data page](https://gdeltproject.org/data.html) — the file layout this pilot reads.
- [The GDELT Project terms](https://www.gdeltproject.org/about.html) — use with citation and link.
- [FIRMS Area API](https://firms.modaps.eosdis.nasa.gov/api/area/), [FIRMS API index](https://firms.modaps.eosdis.nasa.gov/api/), [FIRMS Map Key](https://firms.modaps.eosdis.nasa.gov/api/map_key/), [FIRMS data availability](https://firms.modaps.eosdis.nasa.gov/api/data_availability/), [FIRMS mapserver](https://firms.modaps.eosdis.nasa.gov/mapserver/), [FIRMS archive download](https://firms.modaps.eosdis.nasa.gov/download/) — key requirement, transaction limit, accepted sources and day ranges, regional layer names, sensor coverage dates, NRT-to-standard lag.
- [NASA Earthdata data use and citation guidance](https://www.earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance) — open data permission, attribution, no implied endorsement.
- [NASA EONET v3](https://eonet.gsfc.nasa.gov/api/v3/events) — key-free hazard events.
- [v1.3 feed research](V1.3_FEED_RESEARCH.md) · [v2.0 opportunities](V2.0_OPPORTUNITIES.md) · [production health audit](2026-12-02_PRODUCTION_HEALTH_AUDIT.md) — the prior measurements this note tests and the footprint it is sized against.
