# GEMINI.md — Supply Chain & Vendor Chokepoint API

Project conventions, database schema rules, connector interface contract, `reverse-api-engineer` workflow, and verification commands for this repository.

## Overview

- **Stack:** Python 3.12+, FastAPI, SQLAlchemy 2.0 (async) with `asyncpg` (PostgreSQL) and automatic `aiosqlite` SQLite fallback when `DATABASE_URL` is unset, Pydantic v2, `pydantic-settings`, `httpx`.
- **Scope:** Strictly a headless JSON API (OpenAPI docs only; no frontend UI or HTML templates).
- **Auth:** All `/v1/*` endpoints require the `X-API-Key` header matching `settings.API_KEY`.

## Repository Layout

```text
.github/
  workflows/
    ci.yml                 # GitHub Actions CI (Python 3.12 pytest + live_ingestor CLI checks)
app/
  main.py                  # FastAPI entrypoint, auth dependency, /v1/* routes (incl. discovery endpoints)
  config.py                # Pydantic settings (DATABASE_URL, API_KEY, connector & HTTP flags)
  database.py              # Async SQLAlchemy engine, sessionmaker, init_db, get_db
  models.py                # ORM models (Company, LogisticsNode, SupplierRelationship, DisruptionEvent, IngestionRun)
  schemas.py               # Pydantic v2 API & connector schemas (RawDisruptionPayload, discovery responses)
  connectors/
    __init__.py            # Exports BaseConnector and all 8 built-in connector classes
    base.py                # BaseConnector ABC contract (async def fetch_events)
    elia_grid_congestion.py # Zero-key Belgian/Antwerp Elia CRI grid congestion connector
    ercot_grid_status.py   # Zero-key live ERCOT PRC/EEA grid stress connector
    mock_port_tracker.py   # Reference mock connector (ports + utility outage samples)
    nws_weather_alerts.py  # Zero-key NOAA/NWS active weather alerts connector
    sec_edgar_filings.py   # Zero-key SEC EDGAR submissions connector
    twport_kaohsiung.py    # Zero-key TIPC Port of Kaohsiung live vessel/anchorage connector
    us_port_dwell.py       # Zero-key U.S. port dwell & vessel queue connector (The Dwell Data API)
    usgs_earthquakes.py    # Zero-key global USGS M4.5+ earthquake proximity connector
    README.md              # Built-in connectors & reverse-api-engineer capture/integration guide
  services/
    alert_notifier.py      # Opt-in outbound Discord/Slack/generic webhook alert dispatcher
    entity_resolver.py     # normalize_entity_name() + resolve_entities_with_confidence()
    graph_resolver.py      # Multi-tier BFS traversal + weighted chokepoint risk score
    ingestion_mock.py      # Idempotent seeder for NVDA, AAPL, TSLA
    live_ingestor.py       # CONNECTOR_REGISTRY, anomaly rules, persistence, CLI entrypoint
    scheduler.py           # Opt-in single-flight asyncio IngestionScheduler
    shock_simulator.py     # Read-only counterfactual blast-radius simulator (POST /v1/simulate/shock)
    watchlist_catalog.py   # Opt-in 18-ticker, 14-hub shared chokepoint graph loader & EXTENDED_SEC_CIKS
alembic/
  env.py                   # Async Alembic environment (SQLite batch mode + PostgreSQL asyncpg)
  versions/
    0001_initial_schema.py # Baseline migration matching app/models.py
alembic.ini                # Alembic configuration
tests/
  test_exposure_api.py             # End-to-end async pytest suite (preserve exact contract)
  test_connectors_and_resolver.py  # Offline connector, entity resolver, registry & discovery API tests
  test_scheduler_and_migrations.py # /health, IngestionScheduler lifecycle, and Alembic migration tests
Dockerfile                 # Slim Python 3.12 container image (single-worker uvicorn, /openapi.json healthcheck)
docker-compose.yml         # Optional PostgreSQL 16 (asyncpg) + FastAPI local stack
pyproject.toml             # Package metadata, runtime/dev dependencies, pytest config
```

## Schema & Data Rules

1. **No hardcoded responses in route handlers.** Routes must query SQLAlchemy via `get_db`. This applies equally to `GET /v1/companies` and `GET /v1/nodes`, which must remain `X-API-Key`-protected and must not alter the exact `GET /v1/exposure/{ticker}` JSON contract.
2. **Dynamic graph traversal.** `SupplierRelationship` represents directed edges (`customer_id -> supplier_id`). `tier` is computed dynamically via BFS depth from the requested ticker in `app/services/graph_resolver.py` with cycle protection.
3. **Database compatibility.** Keep SQLAlchemy column types portable between PostgreSQL (`asyncpg`) and SQLite (`aiosqlite`). Always store timestamps as timezone-aware UTC datetimes.
4. **Idempotency & dedup.** `DisruptionEvent` enforces uniqueness on `(source, external_event_id)` when `external_event_id` is present. Repeated runs of `ingestion_mock` or `live_ingestor` must not duplicate records.
5. **Connector decoupling.** Connectors never import FastAPI routes or SQLAlchemy sessions directly; they implement `BaseConnector.fetch_events()` and return `list[RawDisruptionPayload]`. `app/services/live_ingestor.py` owns anomaly thresholding, entity/node resolution, persistence, and `IngestionRun` audit logging.
6. **Entity & node resolution.** `app/services/entity_resolver.py` provides `normalize_entity_name()` (lowercasing, punctuation stripping, `_LEGAL_SUFFIXES` removal) and `resolve_entities_with_confidence()` (priority matching across exact `hub_code`/`ticker`, exact/normalized name, `NODE_ALIASES`/`COMPANY_ALIASES`, `SequenceMatcher` + token-overlap fuzzy matching at `fuzzy_threshold=0.80`, and `free_text` fallback). `live_ingestor.resolve_entities()` delegates to `resolve_entities_with_confidence()` while preserving the `(node, company)` tuple return contract.

## Built-in Connectors, Registry & Settings

- **`CONNECTOR_REGISTRY` (`app/services/live_ingestor.py`)** maps connector keys to `BaseConnector` classes:
  - `mock_port_tracker` → `MockPortTrackerConnector` (default offline deterministic samples)
  - `nws_weather_alerts` → `NWSWeatherAlertsConnector` (zero-key NOAA/NWS alerts for `Port of Los Angeles` / `USLAX` and `ERCOT Central Grid` / `ERCOT-C`)
  - `sec_edgar_filings` → `SECEdgarFilingsConnector` (zero-key SEC EDGAR submissions for `NVDA`, `AAPL`, `TSLA`, rate-limited to `<= 10 req/s`, deduped on `accessionNumber`)
  - `ercot_grid_status` → `ERCOTGridStatusConnector` (zero-key live ERCOT PRC/EEA reserve stress feed for `ERCOT Central Grid` / `ERCOT-C`; quiet when grid is normal)
  - `usgs_earthquakes` → `USGSEarthquakesConnector` (zero-key global USGS M4.5+ GeoJSON feed matched via Haversine radius to all 8 chokepoint hubs)
- **Offline testability:** External connectors accept optional `client: httpx.AsyncClient | None` and `transport: httpx.AsyncBaseTransport | httpx.BaseTransport | None` kwargs so unit tests can inject `httpx.MockTransport` without live network calls.
- **Settings (`app/config.py`):**
  - `ENABLED_CONNECTORS` (default `"mock_port_tracker"`): Comma-separated `CONNECTOR_REGISTRY` keys loaded by `build_default_connectors()`.
  - `HTTP_USER_AGENT` (default `"SupplyChainChokepointAPI/0.1 (contact@example.com)"`): `User-Agent` header for NOAA/NWS requests.
  - `SEC_USER_AGENT` (default `"SupplyChainChokepointAPI/0.1 (contact@example.com)"`): Mandatory descriptive `User-Agent` header for SEC EDGAR requests.
  - `HTTP_TIMEOUT_SECONDS` (default `15.0`): Request timeout for external connectors.
  - `SEC_MAX_FILINGS_PER_TICKER` (default `10`): Recent filings cap per tracked CIK.

## `reverse-api-engineer` Connector Workflow

Use [`kalil0321/reverse-api-engineer`](https://github.com/kalil0321/reverse-api-engineer) to turn public portals (port congestion dashboards, customs/bills of lading registries, regional power grid outage maps, environmental/safety permit portals) into typed Python clients without altering core API routes:

```bash
# 1. Install tool (add [manual] + playwright install chromium only if manual capture is needed)
uv tool install reverse-api-engineer

# 2. Optional: install agent skill
npx skills add kalil0321/reverse-api-engineer

# 3. Verify environment (dry run)
reverse-api-engineer agent --headless --dry-run -p "Fetch target portal data"

# 4. Capture traffic and generate a typed client
reverse-api-engineer agent --prompt "<goal for target portal>"

# 5. Inspect or reuse prior captures in ~/.reverse-api/runs/
reverse-api-engineer list --search "<site>" --json
reverse-api-engineer show <run_id> --json
reverse-api-engineer engineer <run_id>
```

### Integration Rules
- Place generated clients under `app/connectors/<source_name>.py`.
- Wrap each generated client in an adapter implementing `BaseConnector` (`app/connectors/base.py`) that maps raw portal payloads to `RawDisruptionPayload`.
- Register the adapter in `app/services/live_ingestor.py` (`build_default_connectors` / `CONNECTOR_REGISTRY`).
- Keep `LIVE_INGESTION_ENABLED=false` by default in `.env` / `app/config.py`.
- **Security:** Never commit or hardcode captured session cookies, auth tokens, HAR files, or credentials from `reverse-api-engineer` runs inside `app/connectors/`. Load secrets strictly from environment variables.

## Commands

```bash
# Install dependencies (Python 3.12 virtualenv)
uv pip install -e ".[dev]"

# Run API server locally (defaults to SQLite ./chokepoint.db + auto-seed)
uvicorn app.main:app --reload

# List registered connectors in CONNECTOR_REGISTRY
python -m app.services.live_ingestor --list-connectors

# Dry-run default or explicitly selected connectors (no DB writes)
python -m app.services.live_ingestor --dry-run
python -m app.services.live_ingestor --connector nws_weather_alerts --dry-run

# Load extended 18-ticker, 14-hub shared chokepoint graph (idempotent)
python -m app.services.watchlist_catalog

# Run live ingestion orchestrator on demand
python -m app.services.live_ingestor

# Run full async test suite (offline, SQLite + MockTransport)
pytest -v

# Apply or roll back Alembic schema migrations
alembic upgrade head
alembic downgrade base

# Validate or run PostgreSQL 16 (asyncpg) + FastAPI Docker Compose stack
docker compose config
docker compose up --build
```

- **CI (`.github/workflows/ci.yml`)** runs on `push` and `pull_request` to `main` with Python 3.12, executing `pytest -v`, `python -m app.services.live_ingestor --list-connectors`, and `python -m app.services.live_ingestor --dry-run` completely offline (`LIVE_INGESTION_ENABLED=false`, `ENABLED_CONNECTORS=mock_port_tracker`).
- **Docker healthcheck:** FastAPI exposes `/openapi.json` for unauthenticated readiness probes; both `Dockerfile` and `docker-compose.yml` probe `http://127.0.0.1:8000/openapi.json` using Python `urllib.request`.
