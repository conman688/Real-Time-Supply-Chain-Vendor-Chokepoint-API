"""End-to-end async tests for the Supply Chain & Vendor Chokepoint API."""

from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

from app.config import get_settings
from app.connectors.base import BaseConnector
from app.connectors.mock_port_tracker import MockPortTrackerConnector
from app.database import dispose_engine, get_session_factory, init_db
from app.main import create_app
from app.schemas import RawDisruptionPayload
from app.services.ingestion_mock import seed_mock_data
from app.services.live_ingestor import run_ingestion

API_HEADERS = {"X-API-Key": "test-secret-key"}


@pytest.fixture()
async def api_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Spin up an isolated temporary SQLite database and seeded FastAPI client."""
    db_file = tmp_path / "test_chokepoint.db"
    monkeypatch.setenv("DATABASE_URL", f"sqlite+aiosqlite:///{db_file}")
    monkeypatch.setenv("API_KEY", "test-secret-key")
    monkeypatch.setenv("AUTO_SEED_MOCK_DATA", "true")
    monkeypatch.setenv("LIVE_INGESTION_ENABLED", "false")
    get_settings.cache_clear()
    await dispose_engine()

    await init_db()
    session_factory = get_session_factory()
    async with session_factory() as session:
        await seed_mock_data(session, only_if_empty=True)
        # Verify seeding is idempotent.
        await seed_mock_data(session, only_if_empty=False)

    app = create_app()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        yield client

    await dispose_engine()
    get_settings.cache_clear()


async def test_api_key_authentication_enforced(api_client: AsyncClient) -> None:
    missing = await api_client.get("/v1/exposure/NVDA")
    assert missing.status_code == 401

    invalid = await api_client.get(
        "/v1/exposure/NVDA",
        headers={"X-API-Key": "wrong-key"},
    )
    assert invalid.status_code == 401

    valid = await api_client.get("/v1/exposure/NVDA", headers=API_HEADERS)
    assert valid.status_code == 200


async def test_exposure_nvda_exact_schema_and_multitier_traversal(
    api_client: AsyncClient,
) -> None:
    resp = await api_client.get("/v1/exposure/nvda", headers=API_HEADERS)
    assert resp.status_code == 200
    body = resp.json()

    assert set(body.keys()) == {
        "ticker",
        "company_name",
        "overall_chokepoint_risk",
        "active_disruptions_count",
        "dependencies",
    }
    assert body["ticker"] == "NVDA"
    assert body["company_name"] == "NVIDIA Corporation"
    assert 0.0 < body["overall_chokepoint_risk"] <= 1.0
    assert body["active_disruptions_count"] == 1

    # Verify both Tier 1 and Tier 2 dependencies are traversed.
    tiers = {d["tier"] for d in body["dependencies"]}
    assert tiers == {1, 2}

    hsinchu = next(
        d
        for d in body["dependencies"]
        if d["entity_name"] == "Hsinchu Specialty Chemicals Ltd."
    )
    assert hsinchu == {
        "entity_name": "Hsinchu Specialty Chemicals Ltd.",
        "entity_type": "private_supplier",
        "tier": 2,
        "dependency_category": "photoresist_materials",
        "estimated_revenue_impact_pct": 14.5,
        "location": {
            "country": "TW",
            "port_or_hub": "Port of Kaohsiung",
        },
        "active_alert": {
            "severity": "high",
            "event_type": "port_congestion",
            "summary": "Vessel dwell time increased 4.2 days due to typhoon backlog.",
            "source": "AIS_maritime_feed",
            "detected_at": "2026-12-28T12:00:00Z",
        },
    }


async def test_exposure_unknown_ticker_returns_404(api_client: AsyncClient) -> None:
    resp = await api_client.get("/v1/exposure/UNKNOWN", headers=API_HEADERS)
    assert resp.status_code == 404


async def test_alerts_feed_filters_by_severity_and_sector(
    api_client: AsyncClient,
) -> None:
    all_resp = await api_client.get("/v1/alerts/feed", headers=API_HEADERS)
    assert all_resp.status_code == 200
    all_data = all_resp.json()
    assert all_data["count"] == 2

    high_resp = await api_client.get(
        "/v1/alerts/feed",
        params={"min_severity": "high"},
        headers=API_HEADERS,
    )
    assert high_resp.status_code == 200
    high_data = high_resp.json()
    assert high_data["count"] == 1
    assert high_data["alerts"][0]["affected_tickers"] == ["NVDA"]

    semi_resp = await api_client.get(
        "/v1/alerts/feed",
        params={"sector": "Semiconductors"},
        headers=API_HEADERS,
    )
    assert semi_resp.status_code == 200
    semi_data = semi_resp.json()
    assert semi_data["count"] == 1
    assert semi_data["alerts"][0]["logistics_node"] == "Port of Kaohsiung"

    tech_resp = await api_client.get(
        "/v1/alerts/feed",
        params={"sector": "Consumer Technology"},
        headers=API_HEADERS,
    )
    assert tech_resp.status_code == 200
    tech_data = tech_resp.json()
    assert tech_data["count"] == 1
    assert tech_data["alerts"][0]["affected_tickers"] == ["AAPL"]


async def test_webhook_ingest_maps_entities_and_deduplicates(
    api_client: AsyncClient,
) -> None:
    payload = {
        "source": "taipower_grid_scraper",
        "external_event_id": "tp-20261228-001",
        "text": "Unplanned substation outage impacting Hsinchu Science Park wafer fabs.",
        "metrics": {"unplanned_outage": True, "affected_mw": 350},
    }
    first = await api_client.post("/v1/ingest/webhook", json=payload, headers=API_HEADERS)
    assert first.status_code == 201
    first_data = first.json()
    assert first_data["status"] == "ingested"
    assert first_data["severity"] == "critical"
    assert first_data["event_type"] == "power_outage"
    assert first_data["matched_node"] == "Hsinchu Science Park"

    # Re-posting the same (source, external_event_id) must deduplicate.
    dup = await api_client.post("/v1/ingest/webhook", json=payload, headers=API_HEADERS)
    assert dup.status_code == 201
    assert dup.json()["status"] == "duplicate"
    assert dup.json()["disruption_id"] == first_data["disruption_id"]

    # NVDA exposure should reflect the new Tier 1 disruption immediately.
    nvda_resp = await api_client.get("/v1/exposure/NVDA", headers=API_HEADERS)
    assert nvda_resp.status_code == 200
    assert nvda_resp.json()["active_disruptions_count"] == 2
    assert nvda_resp.json()["overall_chokepoint_risk"] > 0.7


async def test_live_ingestor_pipeline_and_ingestion_runs_endpoint(
    api_client: AsyncClient,
) -> None:
    session_factory = get_session_factory()
    async with session_factory() as session:
        runs = await run_ingestion(session, connectors=[MockPortTrackerConnector()])
        assert len(runs) == 1
        assert runs[0].status == "success"
        assert runs[0].records_fetched == 3
        # Two anomalies (Rotterdam dwell_days=4.6, ERCOT unplanned_outage=True); LA nominal (2.1) skipped.
        assert runs[0].disruptions_ingested == 2

        # Re-running the same connector must ingest 0 duplicates.
        second_runs = await run_ingestion(session, connectors=[MockPortTrackerConnector()])
        assert second_runs[0].status == "success"
        assert second_runs[0].records_fetched == 3
        assert second_runs[0].disruptions_ingested == 0

    # TSLA should now expose the Port of Rotterdam anomaly.
    tsla_resp = await api_client.get("/v1/exposure/TSLA", headers=API_HEADERS)
    assert tsla_resp.status_code == 200
    tsla_data = tsla_resp.json()
    assert tsla_data["active_disruptions_count"] == 1
    rotterdam_dep = next(
        d for d in tsla_data["dependencies"] if d["location"]["port_or_hub"] == "Port of Rotterdam"
    )
    assert rotterdam_dep["active_alert"]["severity"] == "high"
    assert rotterdam_dep["active_alert"]["source"] == "mock_port_tracker"

    # AAPL should now expose the ERCOT substation outage alongside Port of Yantian.
    aapl_resp = await api_client.get("/v1/exposure/AAPL", headers=API_HEADERS)
    assert aapl_resp.status_code == 200
    assert aapl_resp.json()["active_disruptions_count"] == 2

    # Observability endpoint should report both runs newest-first.
    runs_resp = await api_client.get(
        "/v1/ingestion/runs",
        params={"source_name": "mock_port_tracker"},
        headers=API_HEADERS,
    )
    assert runs_resp.status_code == 200
    runs_data = runs_resp.json()
    assert runs_data["count"] == 2
    assert runs_data["runs"][0]["disruptions_ingested"] == 0
    assert runs_data["runs"][1]["disruptions_ingested"] == 2


async def test_live_ingestor_records_failed_connector_run(
    api_client: AsyncClient,
) -> None:
    class BrokenConnector(BaseConnector):
        source_name = "broken_portal"
        connector_name = "BrokenConnector"

        async def fetch_events(self) -> list[RawDisruptionPayload]:
            raise RuntimeError("Upstream portal returned 503")

    session_factory = get_session_factory()
    async with session_factory() as session:
        runs = await run_ingestion(session, connectors=[BrokenConnector()])
        assert runs[0].status == "failed"
        assert "503" in (runs[0].error_message or "")

    runs_resp = await api_client.get(
        "/v1/ingestion/runs",
        params={"source_name": "broken_portal"},
        headers=API_HEADERS,
    )
    assert runs_resp.status_code == 200
    assert runs_resp.json()["runs"][0]["status"] == "failed"
