# Connectors & `reverse-api-engineer` Workflow

This directory houses interchangeable ingestion connectors that feed `app/services/live_ingestor.py` without touching FastAPI route handlers or database models.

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

## Adapter Pattern (How to Wire a Generated Client)

1. Place the generated typed client module at `app/connectors/<source_name>.py`.
2. Create an adapter class implementing `BaseConnector` from `app/connectors/base.py`:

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

3. Register the adapter in `app/services/live_ingestor.py` inside `build_default_connectors()` (or pass it explicitly to `run_ingestion()`).
4. Leave `LIVE_INGESTION_ENABLED=false` by default; trigger pulls on demand via:

```bash
python -m app.services.live_ingestor
```

## Secret Hygiene Rules

- **Never** commit or hardcode captured session cookies, bearer tokens, `.har` files, or credentials from `reverse-api-engineer` runs inside `app/connectors/`.
- Always pass credentials via environment variables (or `.env`, which is gitignored).
- Do not modify `app/main.py` route handlers to embed source-specific parsing logic.
