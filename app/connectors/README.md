# Connectors & `reverse-api-engineer` Workflow

This directory houses interchangeable ingestion connectors that feed `app/services/live_ingestor.py` without touching FastAPI route handlers or database models. All connectors implement `BaseConnector.fetch_events()` (`app/connectors/base.py`) and return normalized `RawDisruptionPayload` items.

## Built-in Connectors (`CONNECTOR_REGISTRY`)

`app/services/live_ingestor.py` registers built-in connectors in `CONNECTOR_REGISTRY` and exports their classes from `app/connectors/__init__.py`:

| Registry Key | Class / Module | Behavior & Source |
|---|---|---|
| `mock_port_tracker` | `MockPortTrackerConnector` (`app/connectors/mock_port_tracker.py`) | Deterministic offline port dwell (`Port of Rotterdam`, `Port of Los Angeles`) and utility outage (`ERCOT Central Grid`) samples. Enabled by default (`ENABLED_CONNECTORS=mock_port_tracker`). |
| `nws_weather_alerts` | `NWSWeatherAlertsConnector` (`app/connectors/nws_weather_alerts.py`) | Zero-key NOAA/NWS active alerts (`https://api.weather.gov/alerts/active?point={lat},{lon}`) for `Port of Los Angeles` (`USLAX`) and `ERCOT Central Grid` (`ERCOT-C`). Filters `status == "Actual"`, skips `messageType` in `{"Cancel", "Ack", "Error"}`, maps `Extreme`/`Severe`/`Moderate`/`Minor` to `critical`/`high`/`medium`/`low`, and sends `User-Agent` from `HTTP_USER_AGENT`. |
| `sec_edgar_filings` | `SECEdgarFilingsConnector` (`app/connectors/sec_edgar_filings.py`) | Zero-key SEC EDGAR submissions (`https://data.sec.gov/submissions/CIK{cik}.json`) for `NVDA` (`0001045810`), `AAPL` (`0000320193`), and `TSLA` (`0001318605`), rate-limited to `<= 10 req/s` and capped by `SEC_MAX_FILINGS_PER_TICKER`. Deduplicates on `external_event_id = accessionNumber`, constructs direct archive URLs, maps `8-K` items (`1.02`/`2.05`/`4.02` -> `high`, `1.01`/`2.06`/`8.01` -> `medium`) and `10-K`/`10-Q` (`low`, escalated to `medium` on supply-chain keywords), and sends `User-Agent` from `SEC_USER_AGENT`. |

## Target Public Data Sources

- **Port & maritime congestion dashboards** (berth wait times, container dwell days, vessel queues)
- **Customs & bills of lading registries** (overseas private suppliers → public importer relationships)
- **Regional power grid & outage maps** (industrial substation loads, unplanned outages)
- **Environmental & safety permit portals** (factory expansions, chemical permits, shutdown notices)

## Generating a New Typed Client with `reverse-api-engineer`

Use [`kalil0321/reverse-api-engineer`](https://github.com/kalil0321/reverse-api-engineer) to turn hidden XHR/GraphQL endpoints into typed Python clients:

```bash
# 1. Install CLI (add [manual] + playwright install chromium only if manual capture is needed)
uv tool install reverse-api-engineer
# Optional manual fallback:
# uv tool install "reverse-api-engineer[manual]" && playwright install chromium

# 2. Optional: install the coding-agent skill
npx skills add kalil0321/reverse-api-engineer

# 3. Verify environment prerequisites (dry run)
reverse-api-engineer agent --headless --dry-run -p "Fetch target portal data"

# 4. Run a capture session and generate a typed Python client
reverse-api-engineer agent --prompt "Fetch live berth wait times and container dwell days from <portal URL>"

# 5. Inspect or re-engineer prior captures stored under ~/.reverse-api/runs/
reverse-api-engineer list --search "<site>" --json
reverse-api-engineer show <run_id> --json
reverse-api-engineer engineer <run_id>
```

## Adapter Pattern & `RawDisruptionPayload` Contract

1. Place the generated typed client module at `app/connectors/<source_name>.py`.
2. Create an adapter class implementing `BaseConnector` from `app/connectors/base.py` (accepting optional `client: httpx.AsyncClient | None = None` / `transport: httpx.AsyncBaseTransport | httpx.BaseTransport | None = None` kwargs so unit tests can inject `httpx.MockTransport` completely offline):

```python
from app.connectors.base import BaseConnector
from app.schemas import RawDisruptionPayload


class PortKaohsiungAdapter(BaseConnector):
    source_name = "kaohsiung_port_portal"
    connector_name = "PortKaohsiungAdapter"

    async def fetch_events(self) -> list[RawDisruptionPayload]:
        # Call your generated client here (load any API key/session from env vars only).
        # Map each response record into RawDisruptionPayload.
        return [...]
```

3. Observe `RawDisruptionPayload` invariants (`app/schemas.py` / `app/models.py`):
   - `external_event_id` must be `<= 160` characters (used for `(source, external_event_id)` deduplication).
   - `event_type` must be `1..80` characters; `country` must be a 2-letter ISO code; `detected_at` is normalized to UTC.
   - `live_ingestor.classify_anomaly_severity()` overrides `payload.severity` when `"dwell_days"` is present in `metrics` or `metrics.get("unplanned_outage") is True`. Omit those keys in `metrics` (as `nws_weather_alerts` and `sec_edgar_filings` do) when you want `payload.severity` preserved verbatim.
4. Register the adapter class in `CONNECTOR_REGISTRY` inside `app/services/live_ingestor.py`, export it from `app/connectors/__init__.py`, and opt in via `ENABLED_CONNECTORS` or `--connector <name>` (or pass it explicitly to `run_ingestion()`).

## CLI Usage & Configuration

Leave `LIVE_INGESTION_ENABLED=false` and `ENABLED_CONNECTORS=mock_port_tracker` by default so no external HTTP calls run unintentionally:

```bash
# List all registered connector keys in CONNECTOR_REGISTRY
python -m app.services.live_ingestor --list-connectors

# Dry-run default enabled connectors (mock_port_tracker) without DB writes
python -m app.services.live_ingestor --dry-run

# Dry-run specific connectors via repeatable --connector flags
python -m app.services.live_ingestor --connector nws_weather_alerts --connector sec_edgar_filings --dry-run

# Persist anomalies from configured connectors into the database
python -m app.services.live_ingestor
```

Relevant connector settings in `app/config.py`:

- `ENABLED_CONNECTORS` (default: `"mock_port_tracker"`): Comma-separated `CONNECTOR_REGISTRY` keys loaded by `build_default_connectors()`.
- `HTTP_USER_AGENT` (default: `"SupplyChainChokepointAPI/0.1 (contact@example.com)"`): Descriptive `User-Agent` sent to NOAA/NWS.
- `SEC_USER_AGENT` (default: `"SupplyChainChokepointAPI/0.1 (contact@example.com)"`): Mandatory descriptive `User-Agent` sent to SEC EDGAR.
- `HTTP_TIMEOUT_SECONDS` (default: `15.0`): HTTP request timeout for external connectors.
- `SEC_MAX_FILINGS_PER_TICKER` (default: `10`): Maximum recent filings parsed per tracked CIK.

## Secret Hygiene Rules

- **Never** commit or hardcode captured session cookies, bearer tokens, `.har` files, or credentials from `reverse-api-engineer` runs inside `app/connectors/`.
- Always pass credentials (and real contact strings for `HTTP_USER_AGENT` / `SEC_USER_AGENT`) via environment variables (or `.env`, which is gitignored).
- Do not modify `app/main.py` route handlers to embed source-specific parsing logic.
