# GEMINI.md — Supply Chain & Vendor Chokepoint API

Project conventions, database schema rules, connector interface contract, `reverse-api-engineer` workflow, and verification commands for this repository.

## Overview

- **Stack:** Python 3.12+, FastAPI, SQLAlchemy 2.0 (async) with `asyncpg` (PostgreSQL) and automatic `aiosqlite` SQLite fallback when `DATABASE_URL` is unset, Pydantic v2, `pydantic-settings`, `httpx`.
- **Scope:** Strictly a headless JSON API (OpenAPI docs only; no frontend UI or HTML templates).
- **Auth:** All `/v1/*` endpoints require the `X-API-Key` header matching `settings.API_KEY`.

## Repository Layout

```text
app/
  main.py                  # FastAPI entrypoint, auth dependency, /v1/* routes
  config.py                # Pydantic settings (DATABASE_URL, API_KEY, flags)
  database.py              # Async SQLAlchemy engine, sessionmaker, init_db, get_db
  models.py                # ORM models (Company, LogisticsNode, SupplierRelationship, DisruptionEvent, IngestionRun)
  schemas.py               # Pydantic v2 API & connector schemas (RawDisruptionPayload)
  connectors/
    base.py                # BaseConnector ABC contract
    mock_port_tracker.py   # Reference mock connector (ports + utility outage samples)
    README.md              # reverse-api-engineer capture & integration guide
  services/
    graph_resolver.py      # Multi-tier BFS traversal + weighted chokepoint risk score
    ingestion_mock.py      # Idempotent seeder for NVDA, AAPL, TSLA
    live_ingestor.py       # Connector orchestrator, anomaly rules, CLI entrypoint
tests/
  test_exposure_api.py     # End-to-end async pytest suite
```

## Schema & Data Rules

1. **No hardcoded responses in route handlers.** Routes must query SQLAlchemy via `get_db`.
2. **Dynamic graph traversal.** `SupplierRelationship` represents directed edges (`customer_id -> supplier_id`). `tier` is computed dynamically via BFS depth from the requested ticker in `app/services/graph_resolver.py` with cycle protection.
3. **Database compatibility.** Keep SQLAlchemy column types portable between PostgreSQL (`asyncpg`) and SQLite (`aiosqlite`). Always store timestamps as timezone-aware UTC datetimes.
4. **Idempotency & dedup.** `DisruptionEvent` enforces uniqueness on `(source, external_event_id)` when `external_event_id` is present. Repeated runs of `ingestion_mock` or `live_ingestor` must not duplicate records.
5. **Connector decoupling.** Connectors never import FastAPI routes or SQLAlchemy sessions directly; they return `list[RawDisruptionPayload]`. `app/services/live_ingestor.py` owns anomaly thresholding, entity/node resolution, persistence, and `IngestionRun` audit logging.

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

# Run live ingestion orchestrator on demand
python -m app.services.live_ingestor

# Run full async test suite
pytest -v
```
