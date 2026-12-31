# Keeping Global News Monitor secure

Making GNM publicly accessible meant I had to think about more than getting the website to work. I needed to keep the database private, limit what the public API could do, and pay attention to the software inside the Docker images even when my own code had not changed. The [deployment runbook](DEPLOYMENT.md) records the configuration. This page explains what has already been checked and what still needs work.

## What is already in place

Caddy is the public entrance with HTTPS and response security headers. FastAPI is reached through the internal Docker network, not through a public host port. SSH is restricted, and the managed database firewall allows the VM's exact public IP. The API has a read-only database role. Events ingestion and the optional v1.3 headline worker use separate restricted write roles. Database TLS verifies the hostname. Queries use bound parameters, request limits and statement timeouts; the collectors limit archive sizes and retries. The v1.3 release renders untrusted titles as plain text and validates source URLs. These are layers of protection, not a guarantee against every attack.

## December 3 Linux candidate findings

The [full rehearsal](V1.3_LINUX_VALIDATION.md#security-and-browser-checks) records the exact images, scanner versions and applicability notes. These are recorded scan results, not a new scan or an assessment of the Azure-managed database.

The [security follow-up](V1.3_SECURITY_VALIDATION.md) records the refreshed image comparison, the runtime changes, and their validation. The [advisory inventory](V1.3_ADVISORY_INVENTORY.md) connects each finding in the rehearsal to its upstream source and the application paths that could reach it.

| Image or check | Observed outcome | Next step |
| --- | --- | --- |
| Deployable Python backend | 0 critical; 53 high Debian package/CVE pairs across 13 advisories; no scanner-listed fixes | Check newer supported bases and distro advisories; review reachable code paths. |
| Deployable web image | Seven Alpine findings resolved; 0 critical; one remaining high go-jose/v3 advisory without an upstream v3 patch | Track Caddy updates; no configured public JWK intake in the tested site. |
| Local-only PostgreSQL/PostGIS | Seven fixable findings removed; remaining Debian and gosu advisories include critical findings | Keep isolated locally, never deploy to Azure; review upstream base updates. |
| Git history, selected artifacts and image secrets | No detected matches in reported scans | Repeat on final images and commit; keep credentials and protected backups out of Git. |
| npm / Python dependencies | npm audit reported zero advisories; no high or critical Python package findings in the final image scan | Recheck before rollout. |

I learned that a vulnerability scanner can report a problem in a library even when the application never uses the affected part of that library. That makes it important to trace how the code could be reached. The Caddy finding concerns untrusted RSA JWK parsing. The configured site has no JWK intake. The Azure Compose candidate gives the Python processes zero Linux capabilities and makes the API's root filesystem read-only. Caddy keeps its existing container user so it can read the private keys in the existing volume. It now keeps one capability for binding the web ports, with a read-only root filesystem and writable `/data` and `/config` volumes. The workers keep writable disk space for bounded temporary archive spooling.

## Release checklist (established for v1.3)

1. Refresh scanner databases, scan exact deployable image digests, and check package versions, upstream fixes and changes since the rehearsal. Trivy provides the package findings; Docker Scout can help identify alternate base versions.
2. Prefer supported patched dependencies and base images. Investigate slimmer or alternative bases and unnecessary packages, but verify Python/psycopg, TLS, migration, Caddy, performance, and recovery before replacing an image. Rebuild and rescan the actual replacement.
3. For remaining findings, record affected components, whether fixes exist, reachable paths, current mitigation, and a recheck condition. Do not suppress findings to improve counts. Block rollout for a reachable high-severity issue or an unexplained critical finding in a deployable image.
4. Preserve existing network and database restrictions, validate permissions, and exercise bounded request and concurrency behavior locally. Review host updates and the Azure baseline only with owner approval. Retain previous images for rollback.
5. Continue periodic review after release. Azure handles routine maintenance of the managed PostgreSQL platform; the application VM, OS and Docker images remain our responsibility.

## Where Cloudflare fits

A web application firewall (WAF) can filter incoming web requests before they reach Caddy. Cloudflare can help with malicious requests, bots, DDoS protection and rate limiting. It cannot patch vulnerable Debian libraries, replace Caddy dependencies or update the local PostgreSQL image. These are separate kinds of security work.

GNM uses an Azure-generated `cloudapp.azure.com` hostname. The project controls its Azure label, while Azure manages the parent DNS zone. Cloudflare Free's full setup needs control of a domain and its nameservers. Partial CNAME setup requires a Business or Enterprise plan and control of the relevant DNS records. I kept Azure and Caddy and would reconsider Cloudflare if the project has a domain it controls or if traffic shows recurring abuse worth addressing. [Current Cloudflare review](V1.3_CLOUDFLARE_REVIEW.md)

If a separate owner-controlled domain is approved later, evaluate Free WAF and rate-limit options and origin access restrictions so clients cannot simply bypass the proxy. Verify TLS, DNS, direct-origin access, API and browser behavior, and cost before changes. No Cloudflare service, DNS change, paid resource or origin reconfiguration has been approved or enabled as part of the rehearsal.

References: [Cloudflare WAF](https://developers.cloudflare.com/waf/) · [Primary setup](https://developers.cloudflare.com/dns/zone-setups/full-setup/setup/) · [Partial setup](https://developers.cloudflare.com/dns/zone-setups/partial-setup/setup/) · [Origin protection](https://developers.cloudflare.com/fundamentals/security/protect-your-origin-server/) · [Docker Scout](https://docs.docker.com/guides/docker-scout/).

For now, prioritize refreshed scans, supported patches, documented reachability and the existing low-cost deployment boundary. Production runs **[v1.5.3](V1.5.3_VALIDATION.md#production-rollout)**.

## v2.0.0 local candidate review

The local `v2.0.0` candidate ([validation](V2_VALIDATION.md)) is **not** deployed to Azure. It keeps every `v1.5.3` container, database role, TLS, CSP, method-limit, and Caddy header safeguard in place (`deploy/compose.azure.yaml` and `deploy/Caddyfile` are unchanged from `v1.5.3`). Specific security boundaries added or extended in `v2.0.0`:

- **New observation upstreams (`src/api/observations.py`):** `/observations/events` (NASA EONET v3, 512 KiB cap, 300s cooldown), `/observations/alerts` (US NWS, 1,536 KiB cap, 300s cooldown), `/observations/launches` (Launch Library 2, 128 KiB cap, 900s cooldown), and `/observations/goes/{sector}` (NOAA/CIRA GeoColor, 768 KiB JPEG cap + magic-byte and `image/jpeg` content-type check, 600s cooldown) all use fixed literal HTTPS URLs with no request-built targets, `follow_redirects=False`, no forwarded client headers/cookies, `Accept-Encoding: identity`, streamed raw wire-byte caps, `12 s` outer timeout, and `Retry-After` on cold `503`. External links are constructed strictly from validated IDs/slugs/coordinates (NASA Worldview, `api.weather.gov/alerts/{id}`, `spacelaunchnow.app/launch/{slug}/`) rather than trusting arbitrary URLs from upstream JSON.
- **GOES/EPIC frame pinning:** `/observations/goes/{sector}/file?v=<sha256[:20]>` only serves bytes matching the currently cached version token and never triggers an upstream fetch (`404` on miss/mismatch). `/observations/earth-image/file` also accepts optional `v` matching `image_id`. Both serve `Cache-Control: public, max-age=3600` and `X-Content-Type-Options: nosniff`, relying on Caddy's deferred `header ?Cache-Control "no-store"`.
- **DOM-safe map overlays (`frontend/src/MapEvidence.tsx`):** tooltips and popups for `Shared URLs` polylines and `NASA EONET` markers build DOM elements with `textContent` and validate outbound links through `sourceLink()`.
- **Bounded GKG parsing (`src/domain/gkg_context.py`):** `theme_mask()` rejects fields over 65,536 bytes and uses a bounded regex instead of materializing huge lists; `document_tone()` rejects fields over 256 bytes, checks the exact comma count (`6`), and enforces `[-100, 100]`. Migration `0017_gkg_context` adds `NOT VALID` `CHECK` constraints so new writes cannot violate bounds and requires no new database role grants.
- **Bounded shared reporting (`src/ingestion/shared_reporting.py`):** uses parameterized SQL, `RECORD` cap `5,000` (probing `5,001`), `OFFSET 0` lateral lookup on `raw_events` primary key, and excludes URLs spanning >6 mapped countries.
- **Candidate image/dependency status:** no new Python or npm runtime packages are introduced in `v2.0.0`. Production cutover still requires fresh image builds, SHA-256 verification, Trivy `--ignore-unfixed` scan, and isolated backup restore rehearsal as outlined in [DEPLOYMENT.md](DEPLOYMENT.md#v200-local-candidate-migration-and-rollback-0017_gkg_context).

## v1.5.3 security & resilience release

The `v1.5.3` release (live on Azure December 31, 2026) fixes and verifies:
- **Confirmed vulnerability:** replaced string-based Leaflet `bindTooltip()` calls for earthquake and country-symbol markers in `ActivityMap.tsx` with DOM `span` + `textContent` (preventing HTML interpretation via `innerHTML`).
- **Upstream fetch bounds & cooldowns:** `src/api/observations.py` requests `Accept-Encoding: identity`, rejects unexpected `Content-Encoding`, reads raw wire bytes with `aiter_raw()`, wraps refreshes in a `12 s` `asyncio.wait_for` deadline, applies a `30 s` monotonic failure cooldown (`Retry-After` on cold `503`, stale-if-error when cached), guards integer overflow / deep JSON recursion, and logs bounded outcome fields.
- **Reverse-proxy & container hardening:** `deploy/Caddyfile` switches to deferred `header ?Cache-Control "no-store"` (fixing the duplicate `['no-store', 'public, max-age=3600']` header on the EPIC JPEG), adds `Content-Security-Policy: default-src 'none'; frame-ancestors 'none'` on `/api/*`, and restricts API methods to `GET`/`HEAD` (`405` otherwise). `deploy/compose.azure.yaml` adds `mem_limit`/`pids_limit` on `api` (`256m`, `64`) and `scheduler` (`192m`, `64`) and sets `GNM_DISABLE_DOCS=true`.
- **Reproducibility & DB guardrails:** `requirements.txt` pins all 28 runtime packages to the verified build freeze; `/map/cell` quantizes pole/antimeridian float drift and caps inspection windows at `7 days`.
- **Scans:** Trivy `0.76.2` `--ignore-unfixed --exit-code 1` exited **`0/0`** (`0` Python, `0` Alpine OS, `0` fixable). Unfixed Debian/Caddy base advisories match v1.5.1/v1.5.2 below.

## v1.5.1 image review

The [v1.5.1 scans](V1.5.1_VALIDATION.md#exact-candidate-artifacts) use the same Python backend dependency freeze as v1.4.0 and rebuild the web image (`gnm-v151-web:682bc47`, Caddy `v2.11.9`, Alpine `3.24.4`).

- Backend (`gnm-v151-api:e443424`): **0 critical, 0 fixable high, 0 secrets**; 53 unfixable Debian high entries matching v1.4.0 below.
- Web (`gnm-v151-web:682bc47`): **0 critical, 0 fixable high, 0 secrets**; 1 unfixable high (`github.com/go-jose/go-jose/v3`, `CVE-2026-116587`, no v3 fix, unused) and 24 medium entries matching v1.5.0.

## v1.5.0 image review

The [v1.5.0 scans](V1.5_VALIDATION.md#production-rollout) use the same Python backend dependency freeze as v1.4.0 and rebuild the web image (`gnm-v150-web:f702fcb`, Caddy `v2.11.9`, `x/net v0.64.0`, `klauspost/compress v1.20.2`, Alpine `3.24.4`).

- Backend (`gnm-v150-api:d72b52a`): **0 critical, 0 fixable high, 0 secrets**; 53 unfixable Debian high entries matching v1.4.0 below.
- Web (`gnm-v150-web:f702fcb`): **0 critical, 0 fixable high, 0 secrets**; 1 unfixable high (`github.com/go-jose/go-jose/v3`, `CVE-2026-116587`, no v3 fix, unused) and 24 medium entries (including 19 newly flagged OpenTelemetry OTLP exporter rows from the refreshed Trivy DB — `CVE-2026-162186`, `CVE-2026-162188`, `CVE-2026-162195` alongside the 3 existing `CVE-2026-128085` rows; GNM's Caddyfile configures no tracing or OTLP export pipeline).

## v1.4.0 image review

The [final scans](V1.4_VALIDATION.md#exact-candidate-artifacts) count affected packages. One advisory can appear many times. The following assessment applies to the current Compose roles and Caddyfile.

- Backend, 53 high entries across 16 advisories. Trivy listed no fixed versions. Of those entries, 36 involve util-linux tools such as mount and namespace operations, six involve SQLite features, four involve terminal handling and two involve systemd-homed. Three more involve dpkg source unpacking, ACL operations and Perl archive extraction. The services run as a non-root user without Linux capabilities. They use PostgreSQL and Python ZIP handling. No corresponding request or export path was identified. The two remaining glibc findings involve locale-specific conversions (CVE-2026-146838). The running API reported C.UTF-8 and UTF-8.
- Web, Caddy 2.11.9. The high [go-jose RSA key parsing advisory](https://github.com/go-jose/go-jose/security/advisories/GHSA-mgcc-cww5-fp2q) and two medium entries (CVE-2026-116585 and CVE-2026-116586) have no listed v3 fix. GNM serves static files and proxies API calls. No route accepts client keys or encrypted tokens for processing by go-jose. Reassess before adding authentication or changing certificate sources.
- Three medium entries for CVE-2026-128085 concern OpenTelemetry attribute truncation. Trivy lists 1.47.0 as fixed. Caddy has no tracing pipeline configured here. Track the upstream dependency update and rescan before enabling tracing. No extra module override was added for this unused path.

These findings remain open. Refresh the vulnerability database and scan the saved artifacts before each cutover. Reassess new findings and any changes in privileges or input paths.
