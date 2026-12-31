# Building Global News Monitor

I started Global News Monitor in the second semester of my junior year as a CMDA student at Virginia Tech, and I’ve continued developing it as a senior. I wanted to use the programming, modeling, and statistics I had been studying to explore how news coverage changes across places and over time. The first version was just a Python script that printed results in my terminal. I had experience with programming, math, and data analysis through CMDA, but I had never built and deployed a live dashboard before. I wanted to make something I could actually use and share. As I kept adding to it, I ended up learning much more about databases, web development, and cloud infrastructure than I had originally planned.

## Getting the data into a form I could explore

The first version printed a few news results to the terminal. I started with GDELT's article search API, but hit rate limits and needed consistent fields for the analysis I had in mind. I switched to the Events exports, which arrive in 15-minute files and include machine-coded actors, actions, locations, and a source link. Once I could reliably read the files and translate event codes into labels, the next question was how to keep collecting them without saving the same event twice. [Early project notes](https://github.com/fegalvan/Global-News-Monitor/blob/5d49aa4/README.md)

Even getting the terminal output right took a few attempts. I expanded the CAMEO action dictionary so more of the event codes would have meaningful labels. At one point I changed the parser and stopped getting any output at all. I went back to the approach that was working and fixed the tests. Once I could read the files and make sense of the fields, I wanted to start keeping the data rather than fetching it from scratch every time. [Early parser fix](https://github.com/fegalvan/Global-News-Monitor/commit/3d35393)

One of the more confusing problems early on was that my script said the import had succeeded, but the database was empty. The problem was not the data or the parser. PostgreSQL had not committed the transaction, so the rows were not being saved. Making the transaction boundaries explicit fixed that. Once I started running imports automatically, I also needed a way to pick up after an interruption. A constraint checks the identity of each record, and a checkpoint tracks whether the entire file finished. If an import stops halfway through, the next run can skip rows already saved and finish the file. [Ingestion notes](TECHNICAL_WALKTHROUGH.md#ingestion-and-checkpointing) · [Transaction fix](https://github.com/fegalvan/Global-News-Monitor/commit/e3a2c67)

I was familiar with working with datasets, but keeping a database up to date as new data arrived was a different experience. I decided to store both the original GDELT fields and a cleaned version of each record that was easier to use in SQL. That choice turned out to be important later when I found mistakes in the way I had interpreted the data. As I added tables and indexes, I started using Alembic to keep track of changes to the database structure instead of having to recreate it by hand. I also learned about PostGIS, an extension to PostgreSQL that lets the database work with geographic data such as the coordinates I had been printing in the terminal. To show those points together on a world map, I would eventually need a separate step to group them into squares. [Database and map methods](TECHNICAL_WALKTHROUGH.md#persistence-and-important-queries)

## From SQL to a live site

Before GNM, I was familiar with APIs but had never built one myself. Once the data was being stored in PostgreSQL, I needed a way for the website to request it. FastAPI became the connection between the database and the dashboard. For example, if I selected Vietnam on the map, the charts and news links needed to use the same country and time range. I had to think about how the website would ask for that data and what the API should return.

I used React to build the different parts of the dashboard. TypeScript helped me keep track of what data each part was expecting, and Vite gave me a way to develop the frontend locally and build the files for the actual website. Something I had not considered at first was what would happen if I changed the country while a previous request was still loading. The frontend now cancels outdated requests so the dashboard does not show results from an old selection.

I wanted the collector to keep running even when my computer was off. I looked at different hosting options and ended up using Azure for Students. The application runs on an Ubuntu virtual machine (VM), which I came to think of as another computer that I can access remotely. It has its own CPU, memory, storage, and operating system, but I still need to install and run the software on it.

Docker helped me package that software so I could run it in a consistent environment. I used one image for the Python backend and another for the web server. An image contains the code and dependencies needed to run a service, while a container is an instance created from that image. Docker Compose lets me define the services in a file instead of starting each one manually. The same backend image is used for the API and the scheduler, but they run different Python commands. The scheduler is responsible for collecting new data every 15 minutes. Docker keeps it running; the Python code handles the timing. FastAPI and Caddy stay running so they are ready whenever someone opens the dashboard.

I also decided to use a separate managed PostgreSQL server instead of running the database on the same VM. Both are hosted on Azure, but I learned that Azure manages them differently. With the VM, I manage Ubuntu, Docker, and the application myself. That is Infrastructure as a Service (IaaS). With Azure Database for PostgreSQL Flexible Server, Azure takes care of the underlying database platform, routine maintenance, and backups. That is Platform as a Service (PaaS). I still manage the database schema, data, queries, and permissions. It also gives the database its own CPU and memory, which is useful since my application VM only has 1 GiB of RAM.

Caddy serves the website over HTTPS and forwards requests to FastAPI. The API itself does not need a public port. I learned that I could give it a database account that could only read, while giving the collector a different account with the permissions it needed to save new records. The Azure for Students allowances made the setup affordable. The v1.1 follow-up estimated about $3.65 a month, mostly for the public IP, with a $5 budget and the subscription spending limit enabled. [Deployment and cost breakdown](DEPLOYMENT.md#azure-production-deployment) · [Measured follow-up](V1.1_VALIDATION.md#three-hour-production-follow-up)

![How the v1.2 Azure application and separate database fit together](architecture-v12.svg)

*This was the v1.2 architecture before v1.3 added the separate headline worker. React runs in the visitor's browser, not as another server process.*

## What changed once I could see the data

The country and event displays exposed problems that were easy to miss in individual rows. GDELT uses different code systems for event locations and actor affiliations. `GB` in event geography means Gabon, for example, while the actor code `GBR` refers to the United Kingdom. Some valid event codes were also being lost because their leading zeros matter. The v1.1 correction recovered 9,178 country mappings and restored 5,613 valid CAMEO codes in production, keeping all 178,013 pre-switch event identities. The raw source fields made it possible to repair the normalized records from the original values. [v1.1 correction and cutover](V1.1_VALIDATION.md#production-cutover-and-measured-results)

I wanted a longer view of the reporting without making PostgreSQL recount every record for each chart. With hourly summaries it could add 24 numbers for a day instead of scanning all the underlying rows. That raised another question. If a chart showed zero, had we received all the files for that hour? I kept export coverage separately so the dashboard could tell an observed zero from a gap. The same fixed Azure analytics requests later went from 969 to 567 ms for 24 hours and from 1,352 to 714 ms for seven days. Both comparisons included the compatibility map. [Benchmark details and limits](V1.1_VALIDATION.md#three-hour-production-follow-up)

The first map approach capped the number of cells it returned. The first v1.1 preview avoided cutting any locations out of the totals but grouped them into 15-degree squares. That made the world view too coarse. The finished map used two-degree cells at the world scale and finer cells on zoom, drawing all occupied cells on a single canvas. Automated Chromium runs helped check how the filters and viewport behaved at desktop and phone widths. [Map refinement and comparisons](V1.1_VALIDATION.md#final-refinements-and-preflight-november-24-2026)

By v1.1, changing the database meant changing a site people could already use. I rehearsed the migration on a restored backup so I could check the data and practice getting back to the old version. During the first switch, a fingerprint check stopped the release. The old images stayed in place while collection resumed. Before trying again, I reconciled the records that had arrived in the meantime and verified the corrected check. It was a concrete reason to keep migration tests, image scans, and recovery steps with the release. [Cutover and recovery](V1.1_VALIDATION.md#production-cutover-and-measured-results) · [Backup and rollback runbook](DEPLOYMENT.md#v11-migration-and-rollback)

## Following the reporting behind the numbers

For v1.2, I wanted the dashboard to help someone go from a pattern in the data to coverage they could read. A trend can show which categories changed in two complete periods and open the coverage for either one. A country selected on the map opens a profile, where the selected place, category, and dates also apply to the article links. The Events export gives us the first reference GDELT recorded, so the dashboard shows the source domain and the classification from the associated record. It counts identical URLs together and keeps the original event records available. [Coverage method and limits](TECHNICAL_WALKTHROUGH.md#finding-the-news-coverage-behind-a-change)

Following those links surfaced a record I would have missed in the totals. The dashboard showed what appeared to be a diplomatic visit in Vietnam. The source was an obituary from New York that mentioned the person’s past military service. Comparing the article with the original GDELT file showed where that mistake came from. It also led me to cases our own rules had mislabelled, including a report on employers breaching a wage law that GNM classified as Cyber. [News relevance audit](NEWS_RELEVANCE_AUDIT.md)

I kept the original records available and made the source and classification easier to inspect. I tightened the category rules and tested them on separate sets of articles, which showed both fewer false assignments and some real stories the narrower rules missed. The parser now keeps GDELT’s location precision and actor affiliations. The preview recovers those fields from the original exports and updates the hourly counts for records still on disk. For older summaries whose event detail has expired, category comparisons acknowledge the change in definitions. [Quality follow-up](V1.2_QUALITY_VALIDATION.md)

When v1.2 went live, the worldwide coverage panel was taking nearly three seconds even though it only showed links from the newest 20,000 matching records. Looking at PostgreSQL's query plan showed that it was still reading the whole raw table to find those links. A small change let it look up just the URLs it needed. This was another case where checking the live system helped me understand what happened between a dashboard request and the answer I saw in the browser. [Production validation](V1.2_PRODUCTION_VALIDATION.md#api-response-times)

## Making the links easier to explore

I left the dashboard collecting on Azure for a week after v1.2. It finished all 676 new source slots in the audit window and had nearly 919,000 records when I checked the database. The counts reconciled, but a map of a full week still took about a second and a half inside PostgreSQL. Someone exploring the site also noticed how often coverage seemed to repeat and how little a label like “Make a visit” told them about a link. [One-week production audit](2026-12-02_PRODUCTION_HEALTH_AUDIT.md)

I initially thought the Article List would be the easiest way to get headlines. It had titles, descriptions, and publisher information in smaller files. I tried the minute on the Events filename and the minutes after it, but none of those joins matched. After checking other offsets, I found the matching articles in files from the previous quarter-hour. The Knowledge Graph turned out to be simpler for this job. Its files lined up with the Events exports and supplied slightly more titles in the sample. The Vietnam link could now lead with Gary Sunderman’s name. Its two automated visit records were still visible for anyone who wanted to check how the obituary had ended up on the map. [Feed experiments](V1.3_FEED_RESEARCH.md)

Having titles gave me a way to ask whether two links were about the same story. I tried representing headlines by their words and giving unusual words more weight, a method called TF-IDF. Cosine similarity then measured how closely those weighted word patterns lined up. On the first held-out sample, six suggestions were correct and six matches went undiscovered. Other methods caught more pairs and sometimes joined separate reports. I kept the links browsable and added headline search while collecting better evidence about what a related-coverage feature should suggest. [Pair evaluation](V1.3_FEED_RESEARCH.md#a-first-related-coverage-evaluation)

Once the database had nearly a million records, I noticed that selecting a full week on the map took noticeably longer. PostgreSQL was still reading hundreds of thousands of individual coordinates to work out how many events belonged in each square. I had already used hourly summaries to improve the dashboard's charts, so I explored whether the same idea could work for geographic data. The candidate keeps one row per occupied two-degree cell and UTC hour, including the count and coordinate sums. The database can add those rows for most of the window and still read individual points for partial hours. When someone zooms or applies a filter, the map queries the underlying points so a cell that crosses the viewport edge cannot pull records from outside it. [Local v1.3 validation](V1.3_VALIDATION.md)

Getting titles into a few local files was enough to try the new cards. Keeping them current brought me back to the same questions I had faced with Events. What happens if a file is late, if the worker stops, or if an article turns up again days later? I kept enrichment in a separate, optional process so Events could keep moving. Each pass works through older files that can be retried and leaves a place for a recent one. I also found that an old title’s stored date could fall behind a newer retained reference. Cleanup now looks up the original URL before removing the title. [Worker and recovery notes](DEPLOYMENT.md#v13-enrichment-and-recovery)

I expanded the headline comparison with pairs drawn directly from Events and Knowledge Graph files. The earlier test had started with links GDELT already thought were similar. The new sample showed that the same text can be strong evidence of a shared report and can also come from a publisher’s repeated description. The best conservative cutoff found 11 of 19 confirmed matches on the held-out dates, without incorrectly joining any of the 22 confirmed negatives. Two other suggestions were uncertain from the headlines alone. Checking the publisher revealed that one was actually a false match caused by repeated site metadata, and the other remained unresolved. I left related suggestions out of the candidate and focused on making the existing links easier to explore. Visitors can now see how many links in the sample have a title, and they can keep searching after the first page. [Expanded evaluation](V1.3_RELATED_FOLLOWUP.md)

## Learning to test the actual deployment locally

Up to this point, I had mostly tested the application by running Python, PostgreSQL, and the React development server separately on my Windows computer. The actual website ran in Linux containers on Azure. I wanted to be able to test the same Docker builds before putting them on the live server, so I installed Docker Desktop and WSL 2 on my computer on December 3.

This is when a lot of the Docker terminology started to make more sense to me. I could see the images in Docker Desktop and the containers running from them. I initially thought of the backend as one running service, but the API, Events scheduler, and new headline worker are three different containers created from the same backend image. Each runs a different command. Docker Compose is what defines that arrangement.

I also learned that the Docker Engine running on my computer is completely separate from the one on the Azure VM. I can stop the local containers without affecting the public website. For the local rehearsal, I use a PostgreSQL container instead of the managed Azure database. That means I can test with a protected copy of the data without touching production.

![Local Docker Desktop rehearsal](architecture-local.svg)

The local web container maps port 8445 on my computer to port 443 inside Caddy. The API and database do not need their own published ports because the containers can communicate over their internal network. Seeing this in Docker Desktop helped me understand why the three browsing services need to be running even if I leave the two collection workers stopped.

Another thing I had not thought much about before was where the data goes when a container stops. Docker volumes store the database files and Caddy's certificates separately from the container. During the rehearsal, I could replace the web container without losing its local certificate. That is different from simply deleting a database volume, which would remove its stored data.

Getting the Linux rehearsal to work exposed a few issues that had not come up in the native tests. The build could not find Docker's credential helper until its directory was added to the shell's PATH. The first database migration also failed because it inherited the API's read-only setting. Running the migration with the separate database owner fixed that without giving the public API write permissions. The restored database reached the new schema in 32.3 seconds, and all 283,519 original records matched their saved fingerprints.

I also found out that the scheduler was not shutting down cleanly when it was idle. Docker had to force it to stop. Adding Compose's init process allowed the termination signal to reach the scheduler, and the next measured shutdown took less than half a second. These were small changes, but they taught me that testing an application includes checking how it starts, stops, and recovers, not just whether the website loads.

Security was another part of testing the actual images. I used Trivy to check the packages inside them and Gitleaks to check for credentials in the repository and build artifacts. Some of the security findings came from the operating-system packages bundled with the images, rather than the Python or JavaScript code I had written. Updating the web and local database builds resolved seven findings in each. Other upstream findings remain without scanner-listed fixes, so I am keeping track of them rather than assuming a successful scan means everything is secure. [Linux rehearsal and security findings](V1.3_LINUX_VALIDATION.md) · [Security maintenance](SECURITY.md)

The local tests were encouraging. The headline worker peaked at 43.1 MiB of memory, recovered after being stopped during a pass, and did not prevent Events from completing its scheduled exports. The worldwide map SQL query went from 519 ms to 25 ms on the same local data. But both versions of the seven-day US profile still timed out on Azure, even after asking for only the locations. I paused before deploying to figure out what they were both paying for.

On a fresh copy of the live database, the same queries finished, so I could count the work. PostgreSQL looked up 185,131 raw records to find the names and source hosts it needed. Keeping those two fields alongside the event's country, time, and category let the query read them directly. The new query returned exactly the same results on three countries across both time windows. When the update went onto Azure, both US requests finished in under half a second in the first test. [Production validation and before-and-after timings](V1.3_PRODUCTION_VALIDATION.md#seven-day-country-profiles)

![Shared v1.3 through v1.5 Azure architecture with the headline worker enabled](architecture-v13.svg)

I tried the updated site on Azure with the headline worker still off. The Events scheduler completed two passes, fifteen minutes apart, and the dashboard came back with the same records. I then started the fourth container on the same VM and watched both workers through four more scheduled intervals. The title queue got shorter while Events kept up. I also saw two slower country-profile responses, even though every new sample completed and most took about half a second. That gave me something specific to watch as the database fills out its retention windows. [Staged rollout](V1.3_PRODUCTION_VALIDATION.md)

## Comparing places when the worldwide total changes

One of the more confusing things I ran into with my local preview was a map with points on it next to an empty hourly chart. The dashboard said updates were coming in, which was technically true. My computer had picked up two of the 96 files I needed for the day. I had enough records to put points on the map, but I didn’t have a single complete hour to plot.

I changed the dashboard to show how many files actually arrived. In Trends, a small mark at zero means I have the whole day and nothing matched the filters. A gap means I can’t make that same claim.

I also wanted to know how much of the reporting was about a particular place. In my local archive, the UK went from 6,128 records on December 2 to 6,258 on December 3. If I’d stopped there, I would have missed that its share actually fell. The worldwide count grew faster. That’s why I put the counts and percentages side by side and made the counts links when I still have the underlying records. [How I calculated the shares](TECHNICAL_WALKTHROUGH.md#when-a-count-rises-and-a-share-falls)

My longest uninterrupted stretch of local data was ten days. That was four days short of what I needed to compare two full weeks. The Azure collector had all 1,344 exports for December 15 through 28, so I could check the weekly results against the daily totals and then check each of the five countries separately. [Weekly checks and rollout](V1.4_VALIDATION.md#production-rollout)

Two complete weeks are enough for that comparison. I still need more history to evaluate how well the unusual reporting indicator works across comparable weekdays.

## Putting the headlines next to the map

The map and the list of links used to be several sections apart. I could pick a country and see a count right away, but getting to the articles that might explain it meant scrolling past the charts. In v1.5 the map and Live Signal Feed share the first view on a wider screen, with a region quick-focus bar and a compact telemetry strip right above them. On a phone there’s a shortcut straight to the feed.

That raised a question about what to put first. A headline that shows up on three sites sounds like a good lead until you find out they may all be running the same wire story. In one December sample, three hosts had the same headline about a protest in Israel. [ABC11 credited the Associated Press](https://abc11.com/story/israels-latest-anti-government-protest-turns-violent-new-leader-warns-incitement/20198126/). I couldn’t establish how many independent accounts were behind those links. The monitor starts with the latest records and lets you compare matching headlines yourself.

There was another catch. I asked for a full day ending at midnight on December 29. All 96 files were there, but the newest 240 links with titles covered just two quarter-hour timestamps. That’s why the feed gets a time range of its own.

My first visual pass used a light paper palette, which felt more like a newspaper than a monitoring tool. For the final v1.5.0 release I switched to the dark slate **Night Ops** theme built around the cyan globe favicon, kept the panel tags focused on what each dataset actually measures, adjusted the map and category palettes for contrast, and swapped only the web container after verifying the backend over consecutive scheduled exports on December 30. [Rollout and verification](V1.5_VALIDATION.md#production-rollout)

I used ChatGPT to plan the work, research unfamiliar tools and concepts, talk through technical questions, and review decisions. Codex and other coding assistants helped implement changes, run tests, and assist with reviews and deployment. Git and GitHub preserve the development history and give releases and their validation reports a specific version to point back to. [v1.5.1 release](https://github.com/fegalvan/Global-News-Monitor/releases/tag/v1.5.1) · [v1.5 release](https://github.com/fegalvan/Global-News-Monitor/releases/tag/v1.5.0) · [v1.4 release](https://github.com/fegalvan/Global-News-Monitor/releases/tag/v1.4.0) · [v1.3 history](https://github.com/fegalvan/Global-News-Monitor/commits/v1.3-improvements/) · [v1.2 release](https://github.com/fegalvan/Global-News-Monitor/releases/tag/v1.2.0) · [v1.1 release](https://github.com/fegalvan/Global-News-Monitor/releases/tag/v1.1.0)

## Refinement and the Night Ops stack

By the end of December, I had the dark **Night Ops** theme running on Azure, but the map was still just a grid of squares on top of a dark background. I wanted something that felt more like a real monitoring tool, where you could see the countries and the data together.

The v1.5.1 update replaced those squares with a layered stack. At the bottom is the dark ocean and a coordinate grid. Above that are the interactive country polygons, followed by the translucent density cells. To keep the map readable as the cells fill in, I moved the country borders and labels to the top of the stack. I also added collision-aware labels that stay inside the land areas.

I also realized that loading the full 1:50m world atlas—nearly a megabyte of data—was slowing down the initial dashboard load. I switched to a "lazy" approach: the site starts with a small 1:110m atlas and only downloads the detailed 1:50m version if someone zooms in or clicks a region. It’s the same data, just delivered when it's actually needed.

While testing the v1.5.0 release on a restored copy of the production database, I found a bug in the Trends comparison. If I selected a seven-day window and clicked "Compare shares," the dashboard would open the 24-hour table instead of the week I was looking at. I fixed the links to pass the exact start and end times. I also found that some country names in the GDELT data were out of date—`GV` was showing up as Equatorial Guinea and `LO` was still being labeled as Czechoslovakia. I updated the API to resolve those names to Guinea and Slovakia at query time without having to rewrite any historical records.

The most satisfying fix in v1.5.1 was finally hunting down a `QueryCanceled` warning that had been appearing in the worker logs since v1.4.0. The article title worker was timing out while trying to remove old metadata. It turned out that PostgreSQL was choosing to scan the entire 1.5-million-row table instead of using the index. By breaking the query into two steps and explicitly telling the database not to use a sequential scan for that one task, I dropped the cleanup time from an eight-second timeout to 566 ms on an Azure `EXPLAIN ANALYZE`—and the very first live worker pass cleaned up 1,000 expired titles and 45 old slots in 0.251 seconds with no warnings. [Validation and rollout](V1.5.1_VALIDATION.md)

## Fixing search scope and turning the map into a desk

Testing the live v1.5.1 site exposed an annoying bug: after selecting China on the map or opening `/?country=CH`, opening **Data behind the map** and typing `Japan` returned no matches even though Japan was still in the main dropdown. The list was only filtering the server-scoped totals for the selected country. On top of that, selecting a country jumped the page up to the profile section and replaced the URL instead of pushing a history entry, so the browser's Back button didn't undo the selection.

In v1.5.2, the map list separates **In current filter** from **All countries** and automatically switches to the full catalog when a typed query isn't in the active filter. Selecting a country keeps the map in place with `history.pushState` navigation, and clicking a grid square inspects that cell's category breakdown and newest eight records through a new `GET /map/cell` endpoint (instead of jumping straight to a country filter). I also refined the Night Ops styling into a cleaner **Cartographic Desk** layout with a `11px` type floor, a single `48px` top bar, a mobile bottom navigation bar, optional proportional country circles, and an independent **World Window & Observations** shelf pulling cached NOAA airport weather, USGS M4.5+ earthquakes, and same-origin NASA EPIC imagery alongside verified official links—strictly separated from GDELT's news-coded counts. [v1.5.2 validation and rollout](V1.5.2_VALIDATION.md#production-rollout)

## Improving reliability before v2.0

Right after v1.5.2 went live, a closer security and operations pass turned up four small, concrete surprises that were easy to miss while the dashboard looked healthy:

1. **A Leaflet tooltip string is parsed as HTML.** Our earthquake popups built safe DOM nodes with `textContent`, while the tooltips right above them passed a plain template string to `bindTooltip()`. Both the earthquake and proportional-symbol tooltips now use DOM `span` elements.
2. **Two `Cache-Control` headers beat one.** Checking the live EPIC thumbnail showed Caddy sending `no-store` *and* FastAPI sending `public, max-age=3600` — so browsers obeyed `no-store` and re-downloaded the JPEG anyway. Adding a single `?` (`header ?Cache-Control "no-store"`) made Caddy defer whenever the API sets its own cache header.
3. **Byte caps need raw wire bytes.** Streaming with `aiter_bytes()` checks bytes *after* HTTPX decompresses them. Asking for `Accept-Encoding: identity`, rejecting unexpected encodings, and counting `aiter_raw()` bytes (plus a 12-second total deadline and 30-second failure cooldown) keeps a slow or oversized upstream from stalling our single-worker API.
4. **An old rehearsal stack was quietly still ingesting.** Auditing Docker Desktop showed the December 4 `v1.3` rehearsal had `restart: unless-stopped` and was still pulling GDELT exports every 15 minutes — holding almost a gigabyte of RAM on its own. Stopping it and adding a small read/start/stop helper (`scripts/gnm_docker.ps1`) dropped local memory from 6.4 GiB across 14 containers to ~521 MiB across 3, with zero volumes deleted.

I also simulated Azure's 1-vCPU database locally (`SET max_parallel_workers_per_gather = 0`) against a 1.5M-row backup restore: a 7-day `/map/cell` query on the busiest cell finished in 160 ms with zero disk spills, while a 17-day scan spilled to temp disk at 437 ms — which made capping cell inspection at 7 days an easy call. All 28 Python runtime packages in `requirements.txt` are now pinned cleanly, and `v2.0` ideas live separately in [V2.0_OPPORTUNITIES.md](V2.0_OPPORTUNITIES.md). [v1.5.3 validation and rollout](V1.5.3_VALIDATION.md#production-rollout)

## Putting together the v2.0.0 local candidate

By v2.0, I wanted to understand more than where news was being reported. If the count for a country suddenly went up, were more outlets covering it, or were the same articles producing more records? I also wanted to make better use of the data I was already collecting without increasing my Azure costs.

> **GDELT Events tells us *what happened and where*, while GKG (Global Knowledge Graph) tells us *what the news is talking about and how it's being reported*.**

Both datasets are automatically generated from news coverage. Neither independently verifies an event.

### GKG tone and themes: two extra columns from a ZIP I already download

Until v2.0, I mainly used GKG to recover headlines and language codes. I realized the same files also contained information about the topics and language of each article. Since my headline worker already downloaded those files, I could extract that information without downloading anything extra.

Tone ranges from −100 to +100 and describes the balance of positive and negative language in an article. It does not tell us how serious an event was. Themes give us another way to explore what an article discusses, such as flooding or earthquakes.

One lesson was that the theme names needed careful handling. Searching for just `NATURAL_DISASTER` missed specific flood tags, but accepting every tag beginning with that prefix included ambiguous terms. I settled on an explicit list of ten hazard variants. I also made the new database fields optional so older records and rollback procedures would still work. [GKG methods and replay results](V2_GKG.md)

### Counting links and outlets before any filter

One article can produce several GDELT records. I added two measures alongside the record count: the number of distinct source hostnames and the average number of linked records per URL. This makes it easier to tell whether an increase in records comes with an increase in the breadth of reporting.

These measures describe the same pool of records before article search or pagination. A hostname is not necessarily an independent newsroom, and several outlets may publish the same wire story. [Coverage methods](V2_GKG.md)

### Comparing three and six hours instead of a week

A weekly total can hide changes that happen over a few hours. I added comparisons between the same three- and six-hour periods on consecutive days, along with historical same-weekday baselines.

One example from my December 31 local database restore made the value of this clear:

| China, matched six-hour periods | Earlier | Later |
| --- | ---: | ---: |
| GDELT records | 751 | 869 |
| Distinct source hostnames | 167 | 156 |

Record volume increased while the number of source hostnames fell. Looking at just one of those measures would have given me an incomplete picture.

The same test also showed why I need enough history before calculating an anomaly score. I had five comparable weeks in the restored database, but the method requires eight. The dashboard correctly withheld the score. [Signal methods and measurements](V2_SIGNALS.md)

### Which countries keep showing up in the same article

I added the Shared URLs map layer to explore which countries appear together in the event records associated with an article. The query groups records by URL and counts each qualifying URL once for each country pair.

An early design problem was that filtering to one country before grouping would remove the other country from the results. I moved the country filter after the pairing step. I also excluded broad roundups covering more than six mapped countries. The query uses a bounded sample of 5,000 records.

The lines on this map represent shared reporting, not travel, diplomacy or a verified relationship. [Shared reporting methods](V2_SIGNALS.md)

### Who picked a story up, and which templates are not evidence

The feed already grouped matching headlines across websites. I wanted to see how those groups developed over time, so I added a timeline distinguishing a newly observed hostname from another link on a hostname already seen.

The time is when GDELT recorded the link, not necessarily when the publisher released it. Links from the same batch are shown together rather than assigned an artificial order.

I also improved the grouping rules after finding repeated website descriptions that looked like identical headlines. The revised rules caught a known radio-station template in the earlier evaluation. They remain conservative: the frozen holdout had 100% definite precision but only 31.6% recall. Missing some genuine matches is preferable to presenting unrelated links as one story, and the original links remain accessible. [Story evaluation](V2_STORIES.md)

### A World Window that actually updates

The earlier observation section included three static NASA photos. I wanted it to feel more like a live view of the world, so I replaced those images with regularly refreshed GOES satellite imagery and expanded the existing weather, earthquake and Earth imagery feeds with natural events, severe weather alerts and upcoming launches.

The server caches these feeds so every visitor does not trigger another upstream download. Links take readers to the original sources rather than embedding video players. These observations are separate from the GDELT news counts. [Observation validation](V2_VALIDATION.md)

### Keeping Phase 3 out of the release

I also experimented with a model for identifying related articles. On the earlier labeled holdout, a small logistic regression model reached an F1 score of 0.973, compared with 0.733 for the earlier text-similarity baseline.

That looked promising, but the holdout contained only 41 definite pairs and had already been used before. The model may have learned patterns specific to that sample. More importantly, testing pairs does not tell me whether grouping many articles together will accidentally merge two unrelated stories through a shared article.

I decided to keep this work offline until I have fresh test data and labels for whole story groups. That was a useful reminder that a better score is not enough on its own to justify shipping a model. [Phase 3 research](V2_PHASE3.md)

On December 31, v2.0.0 became the published release. I kept the validation results and follow-up experiments on GDELT Mentions and geographic analysis so I can build on them later. [Release validation](V2_VALIDATION.md) · [Data pilots](V2_DATA_PILOTS.md)
