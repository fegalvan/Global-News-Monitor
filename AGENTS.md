# Working on Global News Monitor

GNM is an independent CMDA student project for readers exploring where and how news-reported activity changes. Connect charts and map selections to the records and original links behind them. GDELT automatically codes news coverage. Event counts, distinct URLs, and independently verified events are different things. Reporting volume measures observed coverage, and sampled classification results describe the sample.

## Where to work

| Area | Entry points |
| --- | --- |
| Export collection and replay | `src/connectors/gdelt/`, `src/pipeline/`, `scripts/run_scheduler.py` |
| Normalization, categories, and queries | `src/domain/events/`, `src/ingestion/`, `sql/` |
| API and command line | `src/api/main.py`, `src/api/dashboard.py`, `python -m src.main --help` |
| Browser dashboard | `frontend/src/`, React, TypeScript, and Vite |
| Schema and deployment | `migrations/versions/`, `compose.yaml`, `deploy/` |

On Azure, the scheduler runs the Python collector on the Linux VM. It writes to a separate managed PostgreSQL server with PostGIS. FastAPI reads from that server under a restricted role. React runs in the visitor's browser. Caddy serves the built frontend and proxies API requests over HTTPS. See the [local setup](docs/LOCAL_DEVELOPMENT.md), [technical walkthrough](docs/TECHNICAL_WALKTHROUGH.md), [API contract](docs/API_REFERENCE.md), and [deployment runbook](docs/DEPLOYMENT.md). The README links the validation reports for each release.

## Development and data safety

- Read the repository and release history, inspect the branch, working tree, and any preview services, and preserve unrelated work. Use a dedicated development branch and make focused commits. Run a local preview on loopback with its own database and storage. Preserve preview data, backups, volumes, and stashes when stopping services.
- Use three distinct environments. A **disposable test database** can be rebuilt by integration tests. An **isolated local preview** contains persistent development data or an approved protected restore. **Production** is the live Azure database and VM. Before any write or test, confirm the host, database name, and role. Use separate disposable databases for `TEST_DATABASE_URL` and `TEST_MIGRATION_DATABASE_URL`. Never point tests, local migration commands, or preview ingestion at production.
- After local setup, run `python -m pytest -q` with the disposable PostgreSQL URLs to include integration and migration tests. From `frontend/`, use `npm ci`, `npm test`, and `npm run build` (includes TypeScript). Use `python -m src.main migrate` on a confirmed local database. Check desktop and phone layouts on a running preview with real retained data where available.
- Retain original payloads and identities. Keep replay idempotent and rollups consistent with normalized records. Use authoritative source exports and exact identity checks for backfills, with a bounded dry run before writes. Keep unknowns unknown. Match time windows, distinguish complete zeros from missing exports, and guard small baselines and changes in category definitions. Check changes against direct SQL, realistic data, and focused fixtures. Label illustrations, local benchmarks, and Azure measurements clearly.

## Release and operating boundaries

Explicit owner authorization is required for production access, deployment, merging to `main`, credential changes, or additional costs. Authorization for one release does not carry forward. Keep the existing low-cost footprint, spending controls, retention, HTTPS, hostname-verified PostgreSQL TLS, firewall restrictions, and separate database roles. The API reads. Ingestion writes application data without administration rights. Use parameterized SQL, validated inputs, and bounded queries. Keep credentials and protected artifacts out of Git, logs, commands, and screenshots.

For an approved release, record the baseline and exact image, source, and dependency identifiers. Scan the actual candidate images. Restore a protected backup in isolation and rehearse the migration, role checks, and recovery before touching live data. Preserve the previous images and configuration. Verify deployment, database integrity, and consecutive scheduled exports before declaring the release healthy. Use the [deployment runbook](docs/DEPLOYMENT.md) for the actual procedure.

## Writing and interface

Use plain labels, show the window and missing data, and link to the method where more detail helps. Keep the README concise and give readers an easy way to try the dashboard.

When editing the [Development Journey](docs/DEVELOPMENT_JOURNEY.md), follow the project from the first Python script through later releases. Use natural first person where the author’s experience is established. Show what prompted an attempt, what the evidence revealed, and what decision followed. Include meaningful setbacks and tradeoffs. Ground observations and credit in commits, reports, and the author’s account. Use neutral wording when the author’s own experience is unknown, and acknowledge ChatGPT and Codex briefly and accurately.

Let the [Technical Walkthrough](docs/TECHNICAL_WALKTHROUGH.md) introduce technical terms where they solve a concrete problem. Keep intuitive examples short and keep the implementation details and math available there. Preserve exact API contracts, executable operational instructions, and the evidence and conclusions in earlier validation reports. Add new measurements with their scope and date.

Write like a CMDA student who is explaining a real project to someone who knows programming but may be new to deployment. Use natural first person and plain words, not polished corporate language or a glossary of technologies. Examples grounded in the history: the early parser that stopped returning results; the import that reported success before committing; the Article List timestamp investigation; the slow worldwide map; seeing one backend image create multiple containers in Docker Desktop. Explain image versus container, Engine versus Compose, time-driven Python versus request-driven API, published ports versus internal networking, independent local and Azure engines, and IaaS versus PaaS when they solve a real question. Keep the story personal without inventing experiences or claiming unaided work. Preserve reproducible commands, measured values, original audit conclusions, and exact identifiers. Keep architecture diagrams consistent with the actual topology and distinguish live releases from local candidates. Document unresolved advisories, applicability, and real fixes separately.
