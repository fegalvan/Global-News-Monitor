# Global News Monitor production health audit — December 2, 2026

*Context:* I wanted to see how the dashboard behaved after leaving it to collect for a week. This dated production baseline is what led me to the v1.3 headline and map work. See the [later local validation](V1.3_VALIDATION.md) and [Linux rehearsal](V1.3_LINUX_VALIDATION.md) for what changed; those are not new Azure measurements.

One week after v1.2.0, the public dashboard was reachable, ingestion was fresh, and all 677 expected export slots from the 15:45 UTC release checkpoint through the latest observed slot were complete. The main reporting views returned data, the seven-day comparison withheld a change when the earlier window was incomplete, and the anomaly indicator withheld its score. In the authenticated follow-up, the original three containers were still running with zero restarts or OOM kills. Azure Monitor showed ample CPU credits and storage headroom. The measurements below distinguish public observations, authenticated checks, the November 25 baselines, and projections.

I checked the public endpoints from one Windows client, read the original GDELT export for one fixed slot, and reviewed the repository and its release evidence. Times are UTC except where marked. No production settings, records, credentials, containers, or images were changed, and no preview or diagnostic service was started. The repository change is this report. [Project history](DEVELOPMENT_JOURNEY.md) · [Release measurements](V1.2_PRODUCTION_VALIDATION.md) · [Operations runbook](DEPLOYMENT.md)

## Ingestion and coverage

| Observation | December 2 result |
| --- | ---: |
| Public normalized reporting count, Nov 18 00:00 through Dec 2 17:00, exclusive | 917,633 records |
| Geolocated records in that window | 891,343 |
| Distinct represented mapped FIPS geographies in that window | 242 |
| Completed source slots, Nov 25 15:45 through Dec 2 16:45, inclusive | 677 of 677 |
| Completed source slots starting with the final images’ first new export, Nov 25 16:00 | 676 of 676 |
| All visible completed historical slots through Dec 2 16:45 | 923 |
| Completed slots in the monitor’s lagged 24-hour window | 96 of 96, zero missing and zero failed |
| Latest checked source slot and its completion | Dec 2 16:45 slot, completed at 16:46:42 |
| Source-slot timestamp to completion, latest check | About 102 seconds |
| Most recent scheduler run | Completed, about 2.4 seconds |

The count of 917,633 is the public result for that fixed window. The later SQL snapshot counted 918,945 raw and normalized rows after the 17:00 export. The FIPS count includes territories and other coded geographies. The Azure scheduler continued collecting during the unattended week.

The public count measures **completed source slots**. One cycle can process several slots or find no work. Checkpoints can end up complete after recovery, which is why the [authenticated follow-up](#scheduler-integrity-and-stored-volume) checks attempts and scheduler logs separately. Point-in-time HTTP success plus a week of completed source slots cannot establish continuous public uptime. The first 87-slot calendar day starts at the original November 23 coverage boundary around 02:15 UTC. That partial day and the days before collection explain the missing prior-week history.

| Complete UTC reporting day | Normalized records by dashboard record time |
| --- | ---: |
| Nov 25 | 116,928 |
| Nov 26 | 95,311 |
| Nov 27 | 88,137 |
| Nov 28 | 62,526 |
| Nov 29 | 56,566 |
| Nov 30 | 96,259 |
| Dec 1 | 117,151 |
| **Mean** | **90,411** |

This seven-day calendar series includes pre-cutover hours on November 25. The separate release-aligned window, November 25 15:45 to December 2 16:45 exclusive, spans 169 hours and contains 631,348 records, or about 89,659 per 24 hours. Actual inserts per day require successful run or checkpoint counters, since source-slot time, record time, and ingestion completion time can differ. The weekend trough and Monday–Tuesday rebound occurred with all expected slots complete. That supports a change in observed source volume rather than a missing-export explanation. A single week cannot establish a recurring weekend pattern. [Public scheduler monitor](https://global-news-monitor.northcentralus.cloudapp.azure.com/api/health/monitor) · [Coverage method](TECHNICAL_WALKTHROUGH.md#compare-equal-periods-and-gate-the-score-on-coverage)

## Data integrity and quality

I paginated the six public Event records pages at a fixed UTC interval, December 2 15:45–16:00, 200 rows per page, then joined them on GDELT global ID to the official 15:45 export. Both sides had 1,026 rows and 1,026 distinct IDs, with zero unmatched IDs and zero mismatches in source URL, original CAMEO code, or original action-country code. Cursor pagination reached the end. The release’s database constraint and replay rehearsal remain the evidence for idempotent writes under retries. This audit did not replay into production.

| Check | Evidence |
| --- | --- |
| Country normalization | 1,007 mapped and 19 source-country missing in the sampled export, with zero unmapped. Across the broader seven-day public stats response, 18,373 of 625,313 rows had unknown country (2.94%). The v1.1 cutover snapshot had 4,930 of 178,013 missing or unmapped (2.77%). Both figures combine missing and unmapped, and source mix differs. |
| CAMEO and classification | Original action codes matched the sample export. The rolling stats response showed four null normalized event codes and four unknown-category fallbacks among 625,313 records. This does not measure how many GDELT actions are supported by publisher text. |
| Precision and actor country | The sample exposed 565 locality, 140 administrative-area, 302 country-level, and 19 no-location entries. Actor country was supplied on 523 first actors and 402 second actors. Empty fields remain unknown. For reference, the release backfill found values on 160,352 and 126,027 of 284,860 eligible records. These are different-sized samples with different source mixes. |
| Coordinates and flags | The fixed seven-day analytics window contained 607,720 geolocated records out of 625,952, leaving 18,232 without a plottable pair (2.91%). The export sample exposed 19 missing-country flags and one low-tone clamp. Private data is needed to split missing coordinates from invalid inputs and compare reject and validation rates across all exports. |
| Category mix | The fixed seven-day window had 397,237 Statements & diplomacy, 91,111 Politics, 73,444 Conflict & military, 55,628 Economics, 4,045 Protest, 3,480 Crisis, and 1,007 Cyber records. These sum to 625,952. Counts reflect the v1.2 rule outputs. |
| Aggregate parity | The current seven-day analytics and history totals agreed at 625,952. Both can use the same rollups. The [authenticated SQL snapshot](#scheduler-integrity-and-stored-volume) independently checks the normalized rows and group counts. |

For publisher checks I used the fixed 24-hour window ending December 2 16:00. I chose five cards from worldwide Varied sources to illustrate label usefulness and read their publisher page titles. GroundUp’s story was about a campaign against violence and FreshPlaza’s was about agricultural export markets. Both had the generic-looking action “Host a visit.” The Pilot headline asked how selling Nvidia chips to China would help the US while the card said “Consider policy option.” The Foo Fighters tour and USPS holiday shipping were low-relevance examples for a public-affairs view. Their upstream actions were already `051` and `010`, respectively. The upstream codes were preserved in all five cases. Headlines establish broad topic and help explain reader feedback. Inferring the precise relationship among actors, action, and geography requires article-body review. This is a targeted illustration, with no estimate of prevalence. [Official 15:45 export](https://storage.googleapis.com/data.gdeltproject.org/gdeltv2/20261202154500.export.CSV.zip) · [GroundUp](https://groundup.org.za/article/hout-bay-activists-mark-16-day-campaign-against-violence/) · [FreshPlaza](https://www.freshplaza.com/north-america/article/9898516/usda-targets-new-agricultural-export-markets-for-2027/) · [The Virginian-Pilot](https://www.pilotonline.com/2026/12/02/jensen-huang-nvidia-china/) · [Exclaim!](https://exclaim.ca/music/article/foo-fighters-extend-take-cover-tour-into-2027) · [WLOS](https://wlos.com/news/local/usps-christmas-shipping-deadlines-2026-holiday-mail-packages-delivery-dates) · [Release quality validation](V1.2_QUALITY_VALIDATION.md)

I also checked the first three Most recent cards in each of Cyber and Crisis for that fixed window. All six publisher titles were readable. The Cyber titles referred to Android malware, banking cyberattack risk, and a political demand that included cyberattacks among its stated concerns. The Crisis titles referred to a disaster declaration, wildfire smoke, and flooding and rescues. The topic matches at headline level in this small selection. The bank risk and political demand examples illustrate why a topical label alone cannot establish an observed incident. The release’s article-body holdout remains the appropriate baseline for false assignments and missed stories. The Cyber and Crisis windows covered 221 records across 73 exact URLs and 605 records across 172 exact URLs, respectively. [Cyber example](https://www.esecurityplanet.com/malware/news-tzrat-android-malware-screen-streaming/) · [Crisis example](https://airqualitynews.com/headlines/wildfire-smoke-from-overseas-can-significantly-worsen-uk-air-quality/)

## Historical analytics

At the fixed end of December 2 16:00, global 24-hour volume was 112,976 versus 114,658, a decrease of 1,682 (1.47%). Both windows had all 96 slots. Statements & diplomacy accounted for −848, Conflict & military for −714, and Economics offset part of the decrease with +248. US Politics rose from 4,634 to 5,426 (+17.09%). The latest 24-hour hourly buckets all had four slots, with observed counts from 3,287 to 7,218.

The latest seven-day window had 672 of 672 slots and 625,952 records. The prior window had 247 of 672 slots and 285,953 observed records. Both worldwide and US Politics responses suppressed absolute and percentage changes, and the worldwide response omitted category contributions. The partial first UTC day returned an observed count with a null chart count and rolling average. The seven-day trailing mean appeared after seven complete calendar days and reached 90,411 for the day ending December 2 00:00. The API reported no category-rule cutoff at the observed revision.

Both global and US Politics anomaly responses showed one usable historical match and a null score. The method needs eight matched, fully covered weekly windows and a median of at least 20. At this Wednesday alignment, seven more weeks put the earliest eligible evaluation around **January 20, 2027**, if comparable coverage and sufficient counts continue. Two complete consecutive seven-day windows can become available sooner, around December 7 once the earliest complete history spans the preceding 14 days. Eligibility is the first opportunity to observe scores. Calibration needs a longer series that includes ordinary variation and independent review of flagged periods. [Method](TECHNICAL_WALKTHROUGH.md#compare-equal-periods-and-gate-the-score-on-coverage)

## Public performance

Four serial HTTPS requests per route and window, measured with curl wall-clock timings. All timed requests returned HTTP 200. Cells show **median (min–max)** in milliseconds. Fixed requests use the same November 25 15:00 end and comparable filters from the release report where available. Current requests end December 2 16:00. Most route comparisons below use 24-hour detail, except the explicit seven-day routes. The fixed seven-day request spans a period with incomplete early collection. US Politics analytics omitted the compatibility map, and the profile omitted its optional source-domain breakdown. Release timings are published medians. Network setup, cache, and load contribute to the differences.

| Request | v1.1 | Initial v1.2 | Final v1.2 | Dec 2 fixed | Dec 2 current |
| --- | ---: | ---: | ---: | ---: | ---: |
| Global analytics, 24h with compatibility map | 636 | 777 | 569 | 879 (713–1,052) | 660 (587–825) |
| Global analytics, 7d with compatibility map | 1,014 | 1,175 | 1,023 | 1,720 (1,396–4,308) | 1,951 (1,918–1,978) |
| Global summary, 24h without map | 320 | 282 | 280 | 342 (292–416) | 300 (261–368) |
| US Politics analytics | 335 | 291 | 266 | 302 (249–377) | 230 (213–285) |
| US Politics country profile | 438 | 398 | 400 | 476 (407–4,233) | 367 (336–2,110) |
| US Politics history | 222 | 244 | 257 | 219 (208–226) | 242 (224–285) |
| Global events, first page | 288 | 263 | 281 | 268 (252–320) | 337 (264–524) |
| Global viewport map | 615 | 652 | 614 | 598 (540–640) | 671 (601–734) |
| Freshness, live | 275 | 211 | 209 | 214 (203–358) | — |
| Global Most recent, 24h | — | 2,664 | 911 | 713 (624–1,670) | 711 (628–1,033) |
| Global Varied sources, 24h | — | 2,665 | 617 | 752 (620–803) | 626 (573–642) |
| Global Varied sources, 7d | — | 2,805 | 630 | 660 (606–763) | 667 (639–703) |
| Global summary, 7d without map | — | — | — | — | 397 (378–487) |
| Global viewport map, 7d | — | — | — | — | 1,767 (1,735–1,910) |
| Global Most recent, 7d | — | — | — | — | 676 (629–714) |

The clearest follow-up is the compatibility-map analytics route. Its fixed seven-day median rose about 68% versus final v1.2, and a fully covered week took about two seconds in all four current samples. The standalone map on the fixed window stayed close to the release median. The two profile spikes both came on the first request of their respective series, and the next three requests were below 515 ms. Client timings alone cannot identify the cause. On current data the rollup-backed 24-hour summary finished substantially faster than the compatibility-map response, and the seven-day URL list stayed close to the 24-hour list, consistent with bounded URL lookup work. Existing time and geography indexes, trigger-maintained rollups, and the URL cap explain the expected query shapes. No current SQL plan or buffer analysis was available to attribute the regression to a particular operator. [v1.2 methodology](V1.2_PRODUCTION_VALIDATION.md#api-response-times) · [Queries and indexes](TECHNICAL_WALKTHROUGH.md#use-the-least-expensive-representation-that-answers-the-question)

## Azure capacity and spending

| Area | November 25 baseline or configuration | Follow-up evidence sought |
| --- | --- | --- |
| Linux VM | 2 vCPUs, 1 GiB RAM, 64 GiB OS disk. At the final release check, 425 MiB available memory and 48 GiB free disk. | Week of CPU and credits, memory/swap, disk and network counters, and container resource/restart history. |
| PostgreSQL | 32 GiB provisioned. The pre-switch hour averaged 14.46% storage used (about 4.51 GiB). Rollout storage peaked at 14.93%. Managed backup retention is configured for seven days. | Current database size, relation and index sizes, growth and WAL, CPU credits, memory, connections, and backup recovery availability. |
| Azure spending | November 25 report cited about $0.13 posted at the pre-switch check, an enabled spending limit, and a $5 budget. About $3.65/month was the estimate under the enrolled allowances and static IPv4 assumption. | December 2 posted charges by meter, remaining credits, eligibility and allowance consumption, and spending limit and budget status. |

At 90,411 records/day, 17 days would retain about **1.54 million records**. Applying the launch sample’s approximately 1.4 kB per record gives about **2.15 GB of event relations and indexes attributable to those records**. This is an order-of-magnitude estimate using an earlier schema and a single observed week. It excludes baseline database use, WAL, churn, backups, operational tables, and supplemental metadata. For the eventual 90-day history, measure occupied hourly country/category groups and their bytes per day. Extending the raw byte rate to 90 days would overstate the archive because raw rows expire separately. The $3.65 estimate remains a documented planning figure. This check did not establish whether the current bill is tracking toward it. [Azure configuration and launch sizing](DEPLOYMENT.md#sizing-and-initial-history) · [Release resource measurements](V1.2_PRODUCTION_VALIDATION.md)

## Security and maintenance

Public HTTP redirected to HTTPS (308). The frontend, readiness endpoint, and monitor returned HTTP 200 over trusted HTTPS. A client connection negotiated TLS 1.3 and the leaf certificate expires **February 22, 2027 at 01:32 UTC**. The runbook documents Caddy on public HTTP/HTTPS, restricted SSH, a VM-IP-only PostgreSQL firewall, hostname verification and separate runtime roles. The [authenticated checks](#operational-security) verify deployed rules and role boundaries. A targeted local Git scan found no private-key, GitHub token, or Azure storage-key patterns in tracked files or visible history. That is a pattern check with limited coverage.

The API image is based on Debian Trixie. I reviewed the previously documented package advisory IDs against Debian’s tracker. The tracked Trixie packages still show vulnerable versions for the reviewed Debian findings. Some newer Debian branches or upstream releases carry fixes, which does not establish a fixed Trixie candidate. The Go JOSE advisory lists no patched v3 version and a patched v4 release at 4.1.6. The release recorded a v3 dependency and reviewed the public Caddy configuration for application exposure. Compare the exact deployed inventory against a freshly built and scanned maintenance candidate before changing images. [Debian tracker](https://security-tracker.debian.org/tracker/) · [Trixie OpenSSL status](https://security-tracker.debian.org/tracker/CVE-2026-107494) · [Trixie util-linux status](https://security-tracker.debian.org/tracker/CVE-2026-78408) · [Go JOSE advisory](https://github.com/advisories/GHSA-mgcc-cww5-fp2q) · [Release image scan](V1.2_PRODUCTION_VALIDATION.md#candidate-security-and-provenance)

## Repeated links and possible v1.3 work

In the 1,026-row official export match, **1,026 distinct event IDs pointed to 274 exact stored URLs**. Of those URLs, 200 appeared on multiple records and the largest group held 29 records. A conservative candidate check removing fragments and `utm_` parameters found no additional merged URL groups in this export. That check leaves other URL variants, redirects, syndication, and independent reporting unmeasured. The fixed worldwide Varied sources response separately reported 20,000 linked records and 4,233 exact URLs within its capped inspected slice. The event feed preserves the rows and the link view already groups exact URLs. [Coverage query behavior](TECHNICAL_WALKTHROUGH.md#finding-the-news-coverage-behind-a-change)

| Type of repetition | What would establish it |
| --- | --- |
| Re-ingested identical event ID | Database identity checks and duplicate-attempt counters; none repeated among the 1,026 sampled API rows. |
| Multiple event records associated with one link | Group exact URLs and inspect coded actions and geographies. This was common in the sample. |
| Near-identical URLs for one article | A conservative canonical candidate key and manual confirmation. Preserve original URLs and avoid dropping content-bearing query parameters. |
| Syndicated copies versus independently reported articles | Publisher metadata and bylines, wire attribution, or permitted snippets. Hostname differences alone cannot distinguish the two. |
| Different coded records about one occurrence | Review event time, entity and place matches, and source evidence. One article can describe several occurrences, and several articles can describe one. |

1. **Monitor map latency and the country-profile timeout.** Keep the summary-first path. On an isolated copy or during a bounded check after the 17-day window fills, compare identical requests and plans, including actual input rows, heap fetches, buffers, and high-percentile latency. Review the profile logs if the isolated 503 recurs. Changes to map preaggregation, indexes, or query budgets need a separate decision backed by those measurements.
2. **Keep the current Azure footprint.** Compare measured relation, backup, WAL, and managed storage growth after detail expiry begins. Watch CPU credits, available memory and outbound transfer. Recheck the current bill and student-credit balance in the account before making any change to services or spending.
3. **Test link grouping and clearer labels on a small offline sample.** Preserve the event counts and original links. Start with exact URL groups and a conservative canonical candidate key. Show the publisher and relevant actor or location beside generic CAMEO actions. A permitted feed or publisher-supplied headline would make cards more useful without guessing titles from URL slugs. Track source diversity separately from event volume.
4. **Evaluate story clustering only after collecting reviewable inputs.** Time and coarse entity or geography blocking can keep comparisons bounded. With permitted headlines or snippets, a local TF-IDF and cosine-similarity baseline is inexpensive. Compare it on hand-labeled same-article, syndicated, independently reported, and distinct-story pairs. Pay particular attention to false merges across recurring stories or different local incidents. Embeddings and entity resolution can help where lexical overlap is weak, but they need multilingual validation and measured CPU, memory, and storage. Use offline batch experiments before considering a service on the 1 GiB VM. Keep independent corroborating sources visible even when a reader can collapse related coverage.
5. **Revisit anomaly behavior and external monitoring separately.** Once enough complete weeks arrive, audit flagged periods and their underlying reporting. An independently configured monitor would close the current external uptime evidence gap if approved.

The public checks did not surface an immediate outage, an active export gap, or a TLS issue. The authenticated findings below resolve or narrow the follow-ups identified during the public pass.

## Authenticated follow-up

The portable Azure CLI in the archived release tools reused the active Azure for Students login. SSH timed out before authentication from this session. I used the established Azure management channel and the existing restricted database roles inside the running containers. The SQL sessions were read-only with statement and lock timeouts. The administrator credential was unnecessary. No keys, access rules, credentials, application data, settings, or images were changed.

### VM, database capacity, and backups

Azure Monitor returned 169 hourly observations from November 25 16:00 through December 2 17:00 UTC. Minima and maxima below are hourly values. They can smooth short query spikes.

| Metric | Mean | Min–max or first → last |
| --- | ---: | --- |
| VM CPU | 1.86% | 1.83–2.55% |
| VM CPU credits remaining | 630.18 | 629.93–630.20 |
| VM memory available | 502 MiB | 436–531 MiB |
| PostgreSQL CPU | 9.24% | 8.63–12.02% |
| PostgreSQL CPU credits remaining | 311.68 | 248.85–314.00, ending at 313.96 |
| PostgreSQL memory used | 61.64% | 53.39–66.20% |
| PostgreSQL active connections | 8.53 | 8.38–8.73 |
| Managed storage used | 4.98 GiB | 4.55 → 5.43 GiB, or 14.57 → 17.40% |
| Managed backup storage | 3.68 GiB | 1.92 → 6.90 GiB |

VM platform counters recorded 0.725 GB inbound and 1.860 GB outbound. At the same pace, a 30-day outbound total would be about 7.9 GB, below the documented 15 GB planning allowance. This is a transfer estimate from platform counters. Metered outbound transfer can differ. The host snapshot had about 486 MiB available RAM, 246 MiB of swap in use, and 48 GiB free disk. The swap counters were cumulative, so the snapshot cannot establish the week’s swap rate. Docker reported about 9 MiB for the scheduler, 22 MiB for the web container, and 34 MiB for the API at the sample. The API sampled at 27% CPU while the host checks were running, which is a point-in-time observation.

The PostgreSQL server was Ready with 32 GiB provisioned, storage auto-grow and high availability disabled, and 7-day local backups. Azure exposed an earliest restore point on November 26 at 02:17 UTC. Geo-redundant backups are disabled. These are control-plane recovery settings and a reported restore point. This audit did not provision a restore or test recovery. The prior release includes the protected restore rehearsal.

The physical footprints of the largest relations were 897 MiB for raw events including indexes and 408 MiB for normalized events including indexes. Hourly counts and their indexes occupied about 12.8 MiB. The server gained about 0.88 GiB of used storage over the monitored week. At the observed event rate, the full 17-day detail window would hold about 1.54 million records. Extending this week's growth rate until the first retained day reaches expiry gives roughly 6–7 GiB total managed storage, including the existing database baseline. Applying the observed hourly table footprint per observed day to 90 days gives roughly 120 MiB for the hourly table and indexes. These are sizing estimates. Growth and space reuse depend on source diversity, WAL, index churn, autovacuum, and how many country/category combinations are active. Measure actual used and free storage again after the first full retention window.

### Billing and spending controls

The owner manually checked the subscription overview on December 2. Azure showed **$0.18 in December spending**, attributed entirely to the public IP, with a **$3.65 monthly forecast**. All **five active free services** were within their allowances, with zero limits exceeded. The authenticated CLI independently confirmed an enabled subscription spending limit and the existing **$5 monthly budget**. Its budget endpoint had roughly $0.155 recorded at the CLI check. The endpoints can post at different times, so the dated owner observation is the December figure reported here. The separate Cost Management query was rate-limited. The linked billing profile returned null current and estimated credit balances, so the remaining student credit could not be verified. Microsoft directs student-account holders to the Sponsorships balance view for the remaining credit amount. [Azure for Students credit guidance](https://learn.microsoft.com/en-us/azure/education-hub/azure-dev-tools-teaching/azure-students-program) · [Billing profile credits API](https://learn.microsoft.com/en-us/rest/api/consumption/credits/get?view=rest-consumption-2024-08-01)

### Scheduler, integrity, and stored volume

The exact export interval was November 25 16:00 through December 2 17:00 UTC, end exclusive. All **676 checkpoints** were complete on the first attempt, with **631,680 newly stored records**, zero duplicate input rows, zero dropped rows, and zero missing archive-coverage entries. Median completion was **101.8 seconds** after the file’s slot timestamp and the maximum was **106.1 seconds**. None exceeded 15 minutes. The ingestion table showed 676 completed scheduled runs in the same wall-clock interval. Container logs additionally included the first run just after the interval, giving **677 starts and 677 exit-zero completions**. This period uses the first new export ingested by the final images. The earlier public count also includes the 15:45 slot, which the final scheduler found already complete.

Direct checkpoint sums for the seven complete UTC days matched the public daily table above, with **90,411/day** on average and a **56,566–117,151** range. For these days the insert counts grouped by source-export day and the observed counts grouped by record day happened to agree. The weekend decline occurred with complete checkpoints, first-attempt completion and zero records dropped.

| Direct check at December 2 17:07 UTC | Result |
| --- | ---: |
| Raw rows and normalized rows | 918,945 each |
| Distinct exact trimmed source URLs | 182,598 |
| Distinct mapped FIPS geographies | 243 |
| Raw without normalized rows or vice versa | 0 in either direction |
| Live and historical summed counts | 918,945 each |
| Hour/country/category groups reconciled | 68,598 |
| Groups with live count or geolocation mismatch | 0 |
| Groups with historical count mismatch | 0 |
| Archive-only groups | 0 |
| Logical PostgreSQL database size | 1,421,424,307 bytes (1.32 GiB) |

The raw identity index was valid and unique on the stored source/deduplication key. The historical schema stores a count per group, while the live schema also stores geolocated counts. The current retained detail covers the entire historical count interval so far, making the direct historical comparison possible. After retention begins dropping source detail, equivalent historical verification will require a preserved pre-expiry baseline for those older hours.

All three deployed containers matched the scanned release images, with zero restarts and zero OOM kills. The retained API logs counted 729 timed dashboard requests and one 5xx. A country-profile SQL cancellation returned HTTP 503 on November 27 at 06:04:40 UTC and took about 12.2 seconds end-to-end. The logs identify a timeout, with no captured plan for that request. This is one observed endpoint failure. Container state and rotated application logs do not establish continuous public uptime.

### Database evidence for the seven-day map

I ran each production query shape once with `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)` in a bounded read-only session for the fixed current window ending December 2 16:00. These are database execution times for the map component and differ from the repeated HTTPS timings above.

| SQL shape | 24h | 7d | 24h → 7d input points |
| --- | ---: | ---: | ---: |
| Worldwide viewport | 495 ms | 1,497 ms | 109,798 → 607,720 |
| Compatibility grid within analytics | 283 ms | 1,517 ms | 109,798 → 607,720 |

All four plans used the partial covering time index `idx_events_map_coordinates` and index-only scan nodes. The scans still performed roughly 89,000 heap visibility fetches. The seven-day viewport touched 5,483 shared buffer blocks, of which 2,582 were reads, while the subsequent compatibility query touched the same number of blocks entirely as cache hits. Both seven-day queries had similar execution times, and neither spilled to temporary blocks. The viewport grouped the 607,720 input points into just 2,422 occupied cells. The compatibility limit of 500 applies after grouping, so it does not reduce the points processed.

The current seven-day bottleneck is the work of scanning indexed coordinate detail and computing the grid for that many points. The observed plan used the intended index, and its similar time with cached input points to per-row and grouping work as a significant cost. The week’s CPU, memory, credit, and connection averages show no sustained capacity constraint. Those averages cannot rule out short contention. Keep summary and map requests separate. A future grid preaggregation experiment would need to prove parity for viewport bounds, zoom, filters, and hour edges before changing the product.

The older fixed seven-day window ending November 25 15:00 contained **272,815** coordinate rows. Its viewport and compatibility SQL took **857 ms** and **678 ms**, respectively, with the same index, only 36 heap fetches each, and no temporary writes. This supports input-volume scaling when comparing the currently complete week with the older partial week. It does not explain the entire change in repeated HTTPS timings for the older fixed request since release. The release report lacks a directly comparable component plan, and end-to-end timings include summary queries, HTTP and client/network effects, and load and cache state.

### Whole-week URL repetition

The 676-export interval contained **631,680 URL-bearing records with 125,451 exact trimmed URLs**. Of those URLs, **91,469 (72.9%)** appeared on multiple coded records. The largest URL group had 198 records. There were on average **5.04 coded records per URL**, with zero duplicate-input records in checkpoint accounting. Exact URLs are useful for article-level navigation. The SQL grouping cannot identify syndicated copies, URL aliases, independently reported versions, or unique real-world events. A useful v1.3 first step is a small hand-labeled candidate set and a precision-focused canonical URL comparison. Similarity scoring and clustering can follow if source text and review labels are available.

For an extra check, I grouped **23,273 distinct URLs** from the 24 hours ending December 2 16:00, by source-export time. Stripping fragments and fields with the `utm_` prefix produced the same number of keys and zero cross-URL merges. That narrow test does not cover redirects, publisher-specific parameters, or other aliases. Its measured yield suggests that this tracking-parameter rule alone would do little for the observed repetition.

### Operational security

Azure showed public inbound access on 80 and 443 and a source-restricted inbound SSH rule on 22. The managed database exposed exactly one firewall rule and its address matched the VM's public IP. Both deployed PostgreSQL roles connected with hostname-verified TLS 1.3. The API role lacked write privileges on normalized events. The ingestion role lacked public-schema create, direct rollup writes, and writes to the schema revision table. These checks used privilege inspection, without attempting a write.

The running images matched the exact identities in the v1.2 release report. That ties the December 2 deployment to the documented scan and dependency inventory. The public advisory review above supplies the current package and vendor status for the carried findings. A fresh scan against the current vulnerability feed is still a separate maintenance check before approving any rebuilt image.

### Data quality and classification

Across the 918,945-row snapshot, raw validation flags included 26,010 missing country values and 541 unmapped codes. Together these flags accounted for **2.89%** of retained records, versus **2.77%** missing or unmapped at the v1.1 cutover. The source coverage and date ranges differ. Other flags included 191 low-tone clamps, 66 partial-coordinate inputs, four bad event codes and four high-tone clamps. A raw flag records a source or validation condition and can differ from the final normalized field. The fallback categories and complete-window rates are shown in the public section.

Canonical event codes were checked by grouping the normalized table and comparing the resulting values with the pinned CAMEO dictionary. Four records had a null normalized code and zero non-null codes were outside the dictionary. Of 918,945 records, **892,610** had plottable coordinates and **26,335** did not (2.87%). Direct hourly parity confirmed the coordinate counts and the coordinate range constraints were validated. The unknown normalized geography count was 26,551.

The supplemental backfill table still held **284,860 records**, with 160,352 first-actor country values, 126,027 second-actor values, and 7,851 upstream geography type-zero values. Each of **634,085** newly ingested rows tested had all three metadata keys in its original JSON payload. Of those rows, 356,020 supplied a first-actor country and 277,687 supplied a second-actor country. The recovered counts match the release backfill, and native keys can still contain empty values. All 200 recent general records and separate samples of 100 Cyber and 100 Crisis records matched the current classification code for both category and recorded rule reason. That checks rule consistency. The publisher-title check above covers topic relevance separately and cannot establish accuracy across the feed.

### Assessment

No immediate intervention is indicated by the observed ingestion, integrity, capacity, or security checks. The current Azure footprint appears sufficient to reach a full 17-day detail window and accumulate 90 days of hourly history at this rate. Long worldwide map requests already have a measurable latency cost, and the forecast assumes comparable source volume and demand. Recheck actual retention behavior, map tail latency, and backup storage before making a capacity or application change. The isolated country-profile timeout is the other operational signal to watch. The audit left production data, configuration, and services in place.
