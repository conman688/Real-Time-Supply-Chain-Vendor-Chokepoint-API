# Real-Time Supply Chain & Vendor Chokepoint API

Headless FastAPI service mapping public equity tickers (`NVDA`, `AAPL`, `TSLA`) to multi-tier private suppliers, logistics hubs, and live operational disruptions. Built on async SQLAlchemy 2.0 (automatic SQLite `./chokepoint.db` fallback or PostgreSQL via `asyncpg`), confidence-scored entity/node resolution (`app/services/entity_resolver.py`), and pluggable `BaseConnector` ingestion (`mock_port_tracker`, zero-key `nws_weather_alerts` and `sec_edgar_filings`, plus custom typed clients generated with [`reverse-api-engineer`](https://github.com/kalil0321/reverse-api-engineer)).

## Quick Start

### Local Development (SQLite fallback)

```bash
uv venv --python 3.12 .venv
source .venv/bin/activate
uv pip install -e ".[dev]"

# Start API server (automatically uses SQLite ./chokepoint.db and seeds mock data)
uvicorn app.main:app --reload
```

OpenAPI documentation is available at `http://127.0.0.1:8000/docs` (schema at `/openapi.json`).

### Docker Compose (PostgreSQL 16 + FastAPI)

```bash
# Validate Compose configuration
docker compose config

# Build and start PostgreSQL 16 (db) + FastAPI (api) on port 8000
docker compose up --build
```

Override defaults (`API_KEY`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`, `API_PORT`, `LIVE_INGESTION_ENABLED`, `ENABLED_CONNECTORS`) via `.env` or shell environment variables. Container healthchecks probe `http://127.0.0.1:8000/openapi.json` via Python `urllib.request`.

## Endpoints

Unauthenticated probe:
- `GET /health` — Readiness check verifying database connectivity (`SELECT 1`) and reporting opt-in scheduler status (returns `503` when DB is degraded; never exposes secrets).

Protected endpoints (all `/v1/*` require `X-API-Key`, default local dev key `dev-chokepoint-key`):

- `GET /v1/exposure/{ticker}` — Multi-tier upstream dependency graph, active alerts, and weighted chokepoint risk score.
- `GET /v1/alerts/feed?min_severity=high&sector=Semiconductors` — Active disruption feed mapped to affected tickers and sectors.
- `GET /v1/companies` — Tracked companies and their `primary_node` (optional filters: `entity_type`, `sector`, `has_ticker`).
- `GET /v1/nodes` — Tracked logistics chokepoint nodes with `active_disruptions_count` and `linked_companies_count` (optional filters: `node_type`, `country`).
- `POST /v1/ingest/webhook` — Accepts raw unstructured or connector-normalized disruption payloads and resolves them to matching logistics nodes / companies via `entity_resolver.py`.
- `POST /v1/simulate/shock` — Read-only "what-if" blast-radius simulator that ranks affected stocks by `risk_delta` for hypothetical port, hub, or supplier outages without writing to the database.
- `GET /v1/ingestion/runs` — Observability log of recent connector ingestion runs.

## Connectors, Entity Resolution & On-Demand CLI

`app/services/live_ingestor.py` exposes `CONNECTOR_REGISTRY` with eight built-in `BaseConnector.fetch_events()` adapters:

- `mock_port_tracker` (`MockPortTrackerConnector`) — Offline deterministic port dwell & ERCOT outage samples (default enabled).
- `nws_weather_alerts` (`NWSWeatherAlertsConnector`) — Zero-key NOAA/NWS active weather alerts for `Port of Los Angeles` (`USLAX`) and `ERCOT Central Grid` (`ERCOT-C`).
- `sec_edgar_filings` (`SECEdgarFilingsConnector`) — Zero-key SEC EDGAR recent submissions (`8-K`, `10-K`, `10-Q`) for `NVDA`, `AAPL`, and `TSLA`, rate-limited to `<= 10 req/s` and deduped on `accessionNumber`.
- `ercot_grid_status` (`ERCOTGridStatusConnector`) — Zero-key live ERCOT Physical Responsive Capability (PRC) and Energy Emergency Alert (EEA) monitor for `ERCOT Central Grid` (`ERCOT-C`). Emits alerts only under reserve stress or non-normal states.
- `usgs_earthquakes` (`USGSEarthquakesConnector`) — Zero-key global USGS M4.5+ earthquakes GeoJSON feed matched via Haversine distance to tracked chokepoint hubs across Taiwan, Japan, China, Korea, Singapore, Malaysia, India, the US, and Europe.
- `us_port_dwell` (`USPortDwellConnector`) — Zero-key U.S. port container dwell days & vessel queues via [The Dwell Data API](https://the-dwell.com/api) (`Port of Los Angeles` / `USLAX` and `Port of Savannah` / `USSAV`).
- `twport_kaohsiung` (`TWPortKaohsiungConnector`) — Zero-key Taiwan International Ports Corporation (TIPC) BIG5 XML anchorage & arrival forecast feeds for `Port of Kaohsiung` (`TWKHH`). Quiet below surge thresholds.
- `elia_grid_congestion` (`EliaGridCongestionConnector`) — Zero-key Elia Open Data Congestion Risk Indicator (`ods183`) for Belgium's `Merksem` (Antwerp port) and `380kV` grid zones (`Port of Antwerp` / `BEANR`). Quiet when risk is `Low`.

Incoming disruption payloads are matched to database `LogisticsNode` and `Company` records via `normalize_entity_name()` and `resolve_entities_with_confidence()` in `app/services/entity_resolver.py` (exact `hub_code`/`ticker`, legal-suffix-stripped normalized names, curated aliases, fuzzy matching, and free-text extraction).

```bash
# List all registered connector keys
python -m app.services.live_ingestor --list-connectors

# Inspect anomalies from default enabled connectors without writing to DB
python -m app.services.live_ingestor --dry-run

# Dry-run specific connectors via repeatable --connector flags
python -m app.services.live_ingestor --connector nws_weather_alerts --connector sec_edgar_filings --dry-run

# Expand from the 3-ticker starter graph to 18 tickers & 14 shared hubs across 4 sectors
python -m app.services.watchlist_catalog

# Persist anomalies from configured connectors (defaults to mock_port_tracker)
python -m app.services.live_ingestor
```

See [app/connectors/README.md](app/connectors/README.md) and [GEMINI.md](GEMINI.md) for connector contract details and instructions on generating and wiring typed API clients with `reverse-api-engineer`.

## Configuration (Environment Variables)

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | `sqlite+aiosqlite:///./chokepoint.db` | Async DB URL (`postgres://` / `postgresql://` normalized to `postgresql+asyncpg://`). |
| `API_KEY` | `dev-chokepoint-key` | Required `X-API-Key` header for all `/v1/*` routes. |
| `LIVE_INGESTION_ENABLED` | `false` | Enables the opt-in background `IngestionScheduler` during FastAPI lifespan. |
| `INGESTION_POLL_INTERVAL_SECONDS` | `900.0` | Poll interval (seconds) when `LIVE_INGESTION_ENABLED=true`. |
| `SCHEDULER_RUN_ON_STARTUP` | `false` | Run one ingestion cycle immediately on startup when enabled. |
| `AUTO_SEED_MOCK_DATA` | `true` | Seeds `NVDA`, `AAPL`, `TSLA` supply chains on empty DB startup. |
| `ENABLED_CONNECTORS` | `mock_port_tracker` | Comma-separated `CONNECTOR_REGISTRY` keys loaded by `build_default_connectors()`. |
| `HTTP_USER_AGENT` | `SupplyChainChokepointAPI/0.1 (contact@example.com)` | `User-Agent` sent to NOAA/NWS API. |
| `SEC_USER_AGENT` | `SupplyChainChokepointAPI/0.1 (contact@example.com)` | Mandatory descriptive `User-Agent` sent to SEC EDGAR API. |
| `HTTP_TIMEOUT_SECONDS` | `15.0` | HTTP request timeout (seconds) for external connectors. |
| `SEC_MAX_FILINGS_PER_TICKER` | `10` | Maximum recent filings processed per tracked CIK. |
| `PORT_DWELL_THRESHOLD_DAYS` | `3.5` | Baseline port dwell anomaly threshold. |
| `PORT_HIGH_DWELL_THRESHOLD_DAYS` | `4.0` | High-severity port dwell threshold. |
| `PORT_CRITICAL_DWELL_THRESHOLD_DAYS` | `6.0` | Critical-severity port dwell threshold. |
| `PORT_QUEUE_WARNING_VESSELS` | `5` | Minimum awaiting-berth vessels to trigger a port queue alert. |
| `ALERT_WEBHOOK_URL` | unset | Opt-in outbound Discord, Slack, or generic JSON webhook URL for new high/critical alerts. |
| `ALERT_WEBHOOK_FORMAT` | `auto` | Payload format: `auto`, `discord`, `slack`, or `generic`. |
| `ALERT_MIN_SEVERITY` | `high` | Minimum severity required to send outbound webhook alerts. |

## Database Migrations (Alembic)

```bash
# Apply migrations to DATABASE_URL (or default SQLite ./chokepoint.db)
alembic upgrade head

# Roll back the initial revision
alembic downgrade base
```

## Testing & CI

```bash
# Run offline async test suite (temp SQLite + httpx.MockTransport, no live internet calls)
pytest -v
```

GitHub Actions (`.github/workflows/ci.yml`) runs on `push` and `pull_request` to `main` on `ubuntu-latest` with Python 3.12, executing `pytest -v`, `python -m app.services.live_ingestor --list-connectors`, and `python -m app.services.live_ingestor --dry-run` with `LIVE_INGESTION_ENABLED=false` and `ENABLED_CONNECTORS=mock_port_tracker`.
