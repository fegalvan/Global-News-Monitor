# Run Global News Monitor locally

I originally developed the collector and dashboard as separate local processes. That is still a useful way to edit code and see changes quickly. The Docker rehearsal adds a second option: testing the packaged Linux application in an environment closer to Azure without using the production database. Start with the native setup below for everyday development, or jump to [the Docker rehearsal](#local-docker-rehearsal).

## Set up your database

### Requirements

- Python 3.12+
- PostgreSQL with PostGIS available on the server. The migration role must be able
  to enable the extension in the database, or an administrator can enable it first.
  On Windows, the PostgreSQL installer and Stack Builder provide both components.

Create a dedicated database, such as `global_news_monitor`, using your local
PostgreSQL tools. The full test suite needs two more databases on loopback,
one for integration tests and one for migration recovery. Both must be
disposable. Check the server, database and role before migrating or testing.

### Install dependencies

```bash
python -m venv .venv
```

Activate it with `source .venv/bin/activate` on macOS/Linux or
`.venv\Scripts\Activate.ps1` in PowerShell, then install dependencies.

```bash
python -m pip install -r requirements.txt
```

### Configure environment

Create a `.env` file at the repository root:

```env
DATABASE_URL=postgresql://username:password@localhost:5432/global_news_monitor
```

Optional:

```env
TEST_DATABASE_URL=postgresql://username:password@localhost:5432/global_news_monitor_test
TEST_MIGRATION_DATABASE_URL=postgresql://username:password@localhost:5432/gnm_migration_test_local
INGEST_BATCH_SIZE=500
INGEST_READINESS_MAX_AGE_MINUTES=60
```

### Prepare the database

Run migrations:

```bash
python -m src.main migrate
```

## Usage

### Ingest the latest export

```bash
python -m src.main ingest
```

Typical first run behavior:

- discovers the latest export
- creates an ingestion run
- claims a checkpoint
- parses and inserts events
- marks the checkpoint as `completed`

Typical second run behavior for the same export:

- sees the checkpoint is already `completed`
- skips reprocessing
- does not insert duplicate rows

Example:

```text
checkpoint_status=completed outcome=already_completed
```

### Inspect recent normalized events

```bash
python -m src.main latest --limit 20
```

### Inspect recent ingestion runs

```bash
python -m src.main runs --limit 10
```

### Inspect aggregate stats

```bash
python -m src.main stats --hours 24
```

### Run the API locally

```bash
uvicorn src.api.main:app --reload
```

### Run continuous ingestion

```bash
python scripts/run_scheduler.py
```

Run the scheduler as a separate process from the API. It starts an ingest
immediately and targets a 15-minute interval between starts. It processes one
export at a time and continues polling after a failed or timed-out run. A
single scheduled pass is available with `python -m src.main sync`. By default
it checks the previous 24 hours and attempts up to eight missing or retryable
exports, reserving room for the newest eligible file. A PostgreSQL advisory
lock serializes the entire pass with other ingests. Failed checkpoints cool
down before retry, and slots beyond the lookback stay as visible coverage gaps.
The original `ingest` command still processes only the latest export.

## Run the dashboard locally

The React and TypeScript dashboard is in `frontend/`. It uses Vite, Leaflet
with bundled Natural Earth boundaries, and Recharts. Node.js 22.12 or later
and npm are required alongside the Python and PostGIS setup above.

After configuring the root `.env` and activating the Python virtual
environment, run these commands from the repository root:

```bash
python -m src.main migrate
python -m src.main ingest
python -m uvicorn src.api.main:app --host 127.0.0.1 --port 8000
```

In a second terminal, start Vite:

```bash
cd frontend
npm ci
npm run dev
```

Open the local URL printed by Vite, usually `http://localhost:5173`. A single
export is enough to check records and links. The first 24-hour comparison
needs two consecutive days of complete exports. You can check available
days under **Trends → Daily counts and source updates**. To keep
data arriving while you use the dashboard, run
`python scripts/run_scheduler.py` in a third terminal from the repository root.

The browser uses `/api` by default. Vite forwards those requests to
`http://127.0.0.1:8000` during development. To override these settings, copy
`frontend/.env.example` to `frontend/.env.local` and edit it:

| Variable | Default | Purpose |
| --- | --- | --- |
| `VITE_API_BASE_URL` | `/api` | Public browser API base, included in the build |
| `API_PROXY_TARGET` | `http://127.0.0.1:8000` | Local Vite proxy destination |

For a static production build, configure the hosting platform to forward
`/api/*` to FastAPI. If using a separate origin directly, configure FastAPI
CORS for the specific frontend origin. Database credentials belong in the
backend environment.

```bash
npm test
npm run build
npm run preview
```

Run those commands from `frontend/`. The build includes a TypeScript check
and writes the static site to `frontend/dist/`.

## Testing

Run the full test suite:

```bash
python -m pip install pytest
python -m pytest -q -rs
```

Set `TEST_DATABASE_URL` to a disposable PostGIS-enabled database to include
PostgreSQL integration tests. The suite applies the complete Alembic chain to
that database and skips database tests when the test URL is absent. The
migration recovery test also needs `TEST_MIGRATION_DATABASE_URL` pointing to
a separate, disposable loopback database whose name starts with `gnm_migration_test`. It
rolls the schema back and tests a failed upgrade before retrying.

The test suite covers:

- parsing and transformation helpers
- categorization logic
- repository behavior
- API responses
- retry classification
- advisory lock behavior
- readiness checks
- catch-up ordering, cooldown, partial-export retry, retention, and coverage

The Events scheduler defaults to a 24-hour lookback, while the optional headline
worker defaults to 6 hours (`GNM_ARTICLE_LOOKBACK_HOURS`). After a local pause
between 6 and 24 hours, Events can catch up slots that the headline worker
skips as outside its window. On a confirmed local database, run a bounded
manual pass to fill those gaps:

```bash
python -m src.pipeline.article_enrichment --end 2026-12-25T00:00:00+00:00 --lookback-hours 24 --max-slots 12
```

For deployment and historical test results, see the [deployment guide](DEPLOYMENT.md#v150-cutover-and-rollback) and [v1.5 validation](V1.5_VALIDATION.md#production-rollout).

## Local Docker rehearsal

The public site uses its own Docker Engine on Azure; Docker Desktop on a workstation is a separate engine. On Windows the Linux backend runs under WSL 2. From a new PowerShell window, check that the local engine is reachable and configured for Linux:

```powershell
docker version
docker info --format '{{.OSType}} {{.Architecture}}'
docker compose version
```

The tested target is `linux/amd64` (`x86_64`), matching the Azure VM. A working engine does not mean GNM is already running. Compose creates the containers from the images and starts their commands. See [the image-to-container explanation](TECHNICAL_WALKTHROUGH.md#from-an-image-to-a-running-application).

![Isolated v1.3 rehearsal on a workstation](architecture-local.svg)

The base Compose file includes PostgreSQL. The production overlay uses a separate database, so the December 3 rehearsal combined the base and overlay with an isolated local override, restricted local roles, and loopback-only ports. The temporary override, protected restore and credentials are intentionally not tracked. Do not point the production overlay at live credentials to reproduce a local test. For the owner workstation only, the `gnm-v13-linux` rehearsal helper and isolated data already exist under the ignored `downloads/v13-linux/` directory. From the repository root:

```powershell
& .\downloads\v13-linux\preview.ps1 start
& .\downloads\v13-linux\preview.ps1 stop
```

Keep `web`, `api`, and `postgres` running for browsing; the scheduler and optional headline worker can remain stopped to keep a fixed sample. The tested local URL is `https://localhost:8445/` with the rehearsal's own CA. Use the public CA copy at `downloads/v13-linux/root.crt` for verification rather than disabling certificate checks or exposing the preview publicly. These artifacts are workstation-specific, not prerequisites for the native setup above. In Docker Desktop, expand `gnm-v13-linux` to see the containers and their images. Project Stop preserves the named volumes. Do not delete the volumes, protected backup, or disposable-test evidence as routine cleanup.

For a fresh isolated Linux rehearsal, build the checked-in Dockerfiles, create separate local databases and roles, bind web ports to loopback, and verify the exact image and schema before running tests. Use the [deployment runbook](DEPLOYMENT.md#v13-enrichment-and-recovery) and [completed Linux rehearsal](V1.3_LINUX_VALIDATION.md) for the tested topology, permissions, migration-owner session and recovery evidence. Never use the same database for preview, integration tests and migration recovery tests.

### GNM Docker crash course

A quick mental model for what shows up in Docker Desktop:

- **Image:** A read-only blueprint built from a Dockerfile (one for the Python backend, one for `web`, and one for `postgres`).
- **Container:** A live process started from an image with its own command (`api` running Uvicorn is a container).
- **Volume:** Persistent storage Docker keeps outside containers so data survives restarts (`postgres-data`, `caddy-data`, `caddy-config`).
- **Compose:** The recipe (`compose.yaml`) that wires images, containers, volumes, ports, and env vars together with one command.

**Why 1 backend image becomes 3 containers (and `web` is just 1):** `compose.yaml` reuses `global-news-monitor-backend` (`deploy/Dockerfile.api`) and just swaps the startup command: `api` serves FastAPI/Uvicorn requests, `scheduler` runs `scripts.run_scheduler` on a timer, and `article_enrichment` (optional `enrichment` profile) fetches article titles. Sharing one image keeps them smaller and stops Python dependencies from drifting. `web` (`deploy/Dockerfile.web`) needs only one container because Caddy serves the built React files and forwards `/api` requests in one process.

| Area | Local Docker (`compose.yaml` / rehearsal) | Azure production (`deploy/compose.azure.yaml`) |
| --- | --- | --- |
| **Where Postgres lives** | `postgres` container with `postgres-data` volume | Separate managed PostgreSQL server (`postgres` moved to `embedded-db` profile) |
| **Ports / HTTPS** | Loopback-only (`https://localhost:8445/` in rehearsal) with a local CA (`root.crt`) | Ports `80`/`443` via Caddy using `SITE_ADDRESS` (drops caps except `NET_BIND_SERVICE`) |
| **Env / secrets** | Base file uses `POSTGRES_PASSWORD` (rehearsal override uses restricted roles) | Separate URLs per service: `GNM_READ_DATABASE_URL`, `GNM_WRITE_DATABASE_URL`, `GNM_ARTICLE_DATABASE_URL` |
| **What runs continuously** | `web`, `api`, `postgres` (`scheduler` & `article_enrichment` optional for fixed data) | `web`, `api` (read-only FS, no migrate on boot), `scheduler`, plus `article_enrichment` |

### What is in my Docker Desktop

Three names matter, and all of them are local. Azure runs its own Docker Engine, managed PostgreSQL server, and scheduler.

| Name you see | What it is | Who writes its data | Safe default |
| --- | --- | --- | --- |
| `gnm-v13-dec04-rehearsal` | Old Dec 4 v1.3 rehearsal (`postgres`, `api`, `scheduler`, `article_enrichment`, `web` on `https://localhost:8448/`). | Its own `scheduler` and `article_enrichment` ingest GDELT exports every 15 minutes into `gnm-v13-dec04-restore-data`. | Keep **stopped**. It duplicates Azure ingestion, and its 17-day retention pruned older Dec 4 rows (the durable archive is `.ssh/gnm-v13-dec04-backup/production.dump`). |
| `gnm-v13-linux` | Old v1.3 fixed sample (304,502 events, Nov 23–Dec 3, 2026) at `https://localhost:8445/`. | Nobody (scheduler stopped Dec 3). | Keep the volume; stop containers when idle. |
| `gnm-v152-preview`, `gnm-v152-api`, `gnm-v152-tests`, `gnm-v152-op-restore` | Current local set: isolated preview DB, preview API (`http://127.0.0.1:8186`), disposable pytest DBs (`127.0.0.1:55582`), and isolated 1.5M-row backup restore. | Only local `migrate`, `ingest`, and `pytest`. | Keep `preview` + `api` + `tests` when working; keep `op-restore` stopped when idle. |

Use [`scripts/gnm_docker.ps1`](../scripts/gnm_docker.ps1) for safe day-to-day control — it only runs `ps`, `inspect`, `stats`, `system df`, `start`, and `stop` (never `rm`, `rmi`, `volume rm`, `prune`, or `compose down`):

```powershell
& .\scripts\gnm_docker.ps1 status       # what is running, stopped, and holding RAM/disk
& .\scripts\gnm_docker.ps1 quiet        # stop duplicate ingestion + old previews + finished restores (deletes nothing)
& .\scripts\gnm_docker.ps1 preview-up   # start isolated local preview (127.0.0.1:8186)
& .\scripts\gnm_docker.ps1 test-up      # start disposable pytest DBs (127.0.0.1:55582)
```

**Why old stacks start by themselves:** `compose.yaml` sets `restart: unless-stopped` on `postgres`, `api`, `web`, and `&backend` workers. Any Compose stack left running auto-starts with Docker Desktop — including its scheduler. Running `docker stop` (or `gnm_docker.ps1 quiet`) marks them intentionally stopped without touching any data volume.

**Safe cleanup rule:** `docker builder prune` frees unused build cache only. Never add `--volumes` or run `docker compose down -v` unless you have verified an external backup restore first. Keep current release images plus one rollback pair (the current release and its verified rollback version).

## Checking v2.0.0 locally

The `v2.0.0` release adds migration `0017_gkg_context` (three nullable columns on `article_metadata`: `gkg_slot`, `gkg_tone`, `gkg_theme_mask`). Apply it only on a confirmed local or disposable database before running the API or headline worker:

```bash
python -m src.main migrate
```

No new environment variables, Docker services, role grants, or runtime packages are required. To verify the new pieces locally without calling external hosts:

- From the repository root with disposable `TEST_DATABASE_URL` and `TEST_MIGRATION_DATABASE_URL`: `python -m pytest -q -rs` (includes `test_short_windows.py`, `test_shared_reporting.py`, `test_article_enrichment.py`, `test_observations.py`, and migration recovery through `0017_gkg_context`).
- From `frontend/`: `npm test` (includes `tests/story-evidence.test.mjs`) and `npm run build`.
- To replay GKG tone/theme extraction offline against the saved feed sample (`downloads/v13-feed-sample`), see the snippet in [V2_GKG.md](V2_GKG.md#local-replay-on-december-31-2026).
- On a running local preview with retained data, check `/api/history` for `short_windows` (3h/6h), `/api/shared-reporting` for co-located URL pairs, `/api/coverage` and `/api/briefing` for `distinct_hosts` and `records_per_url` (plus `gkg_tone`/`gkg_themes` on newly enriched rows), the **Latest Batch Feed** host-pickup timeline and boilerplate guard, and **World Window** tabs (`Americas`, `Pacific`, `Sunlit Earth`, `Natural events`, `Quakes`, `Weather`, `US alerts`, `Launches`). Live Azure production stays on `v1.5.3`; see [V2_VALIDATION.md](V2_VALIDATION.md) for recorded candidate checks.

Keep local Docker stacks tidy with `.\scripts\gnm_docker.ps1 status` and `.\scripts\gnm_docker.ps1 quiet` before starting a new candidate rehearsal so old `restart: unless-stopped` stacks (like `gnm-v13-dec04-rehearsal`) do not duplicate GDELT ingestion or crowd WSL memory. Never run `docker compose down -v` or delete volumes unless an external backup restore is verified first.

## Checking the v1.5 briefing

Use the existing frontend and API commands above. No additional environment variables, tables or model services are required. The map uses the bundled country boundaries. The three credited images ship with the frontend. To see headlines, select a retained period that also has article metadata. For a read-only restore, set a custom UTC range ending near its last successful export. A stale heartbeat is expected on an archive.

Compare `/api/briefing` and `/api/coverage` with the same start, end, country and category. The inspected counts should agree on a fixed snapshot. Try an empty period and a period with links but missing titles. In both cases the original coverage section remains available. For the matching regression tests keep the repository’s `docs/V1.3_RELATED_FOLLOWUP_PAIRS.json` alongside the frontend directory.
