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

GNM uses an Azure-generated `cloudapp.azure.com` hostname. The project controls its Azure label, while Azure manages the parent DNS zone. Cloudflare Free's full setup needs control of a domain and its nameservers. Partial CNAME setup requires a Business or Enterprise plan and control of the relevant DNS records. I would keep Azure and Caddy for v1.3 and reconsider Cloudflare if the project has a domain it controls or if traffic shows recurring abuse worth addressing. [Current Cloudflare review](V1.3_CLOUDFLARE_REVIEW.md)

If a separate owner-controlled domain is approved later, evaluate Free WAF and rate-limit options and origin access restrictions so clients cannot simply bypass the proxy. Verify TLS, DNS, direct-origin access, API and browser behavior, and cost before changes. No Cloudflare service, DNS change, paid resource or origin reconfiguration has been approved or enabled as part of the rehearsal.

References: [Cloudflare WAF](https://developers.cloudflare.com/waf/) · [Primary setup](https://developers.cloudflare.com/dns/zone-setups/full-setup/setup/) · [Partial setup](https://developers.cloudflare.com/dns/zone-setups/partial-setup/setup/) · [Origin protection](https://developers.cloudflare.com/fundamentals/security/protect-your-origin-server/) · [Docker Scout](https://docs.docker.com/guides/docker-scout/).

For now, prioritize refreshed scans, supported patches, documented reachability and the existing low-cost deployment boundary. Production runs v1.3.0 ([production validation](V1.3_PRODUCTION_VALIDATION.md)); v1.4 remains a candidate branch until refreshed scans, rehearsal checks, and owner authorization are complete.
