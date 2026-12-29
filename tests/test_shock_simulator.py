"""Tests for the read-only POST /v1/simulate/shock what-if blast-radius endpoint."""

from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select

from app.config import get_settings
from app.database import dispose_engine, get_session_factory, init_db
from app.main import create_app
from app.models import DisruptionEvent
from app.services.watchlist_catalog import seed_extended_watchlist

API_HEADERS = {"X-API-Key": "test-secret-key"}


@pytest.fixture()
async def sim_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = tmp_path / "shock_sim.db"
    monkeypatch.setenv("DATABASE_URL", f"sqlite+aiosqlite:///{db_file}")
    monkeypatch.setenv("API_KEY", "test-secret-key")
    monkeypatch.setenv("AUTO_SEED_MOCK_DATA", "true")
    monkeypatch.setenv("SEED_EXTENDED_WATCHLIST", "true")
    monkeypatch.setenv("LIVE_INGESTION_ENABLED", "false")
    get_settings.cache_clear()
    await dispose_engine()

    await init_db()
    session_factory = get_session_factory()
    async with session_factory() as session:
        await seed_extended_watchlist(session)

    app = create_app()
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client, session_factory

    await dispose_engine()
    get_settings.cache_clear()


async def test_simulate_shock_auth_and_validation(sim_client) -> None:
    client, _sf = sim_client
    assert (await client.post("/v1/simulate/shock", json={"hub_codes": ["KRPUS"]})).status_code == 401
    empty = await client.post("/v1/simulate/shock", json={}, headers=API_HEADERS)
    assert empty.status_code == 422
    unknown = await client.post(
        "/v1/simulate/shock",
        json={"node_names": ["Nonexistent Atlantis Port"]},
        headers=API_HEADERS,
    )
    assert unknown.status_code == 404


async def test_simulate_port_of_busan_shock_is_read_only_and_ranked(sim_client) -> None:
    client, session_factory = sim_client
    async with session_factory() as session:
        before_count = int(await session.scalar(select(func.count(DisruptionEvent.id))) or 0)

    resp = await client.post(
        "/v1/simulate/shock",
        json={
            "node_names": ["Busan"],
            "severity": "critical",
            "event_type": "port_closure",
        },
        headers=API_HEADERS,
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["resolved_nodes"] == ["Port of Busan"]
    assert body["affected_tickers_count"] == 5
    impacted_tickers = {i["ticker"] for i in body["impacts"]}
    assert impacted_tickers == {"NVDA", "AMD", "MSFT", "GOOGL", "AMZN"}

    # Sorted by risk_delta descending; pure cloud tickers with 0 baseline risk show positive delta.
    deltas = [i["risk_delta"] for i in body["impacts"]]
    assert deltas == sorted(deltas, reverse=True)
    assert all(i["simulated_risk"] >= i["baseline_risk"] for i in body["impacts"])
    assert all(i["simulated_active_disruptions"] == i["baseline_active_disruptions"] + 1 for i in body["impacts"])

    # Simulation must NEVER write to disruption_events.
    async with session_factory() as session:
        after_count = int(await session.scalar(select(func.count(DisruptionEvent.id))) or 0)
    assert after_count == before_count


async def test_simulate_supplier_and_sector_filter(sim_client) -> None:
    client, _sf = sim_client
    resp = await client.post(
        "/v1/simulate/shock",
        json={
            "company_names": ["TSMC"],
            "severity": "high",
            "sector": "Semiconductors",
        },
        headers=API_HEADERS,
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["resolved_companies"] == ["Taiwan Semiconductor Manufacturing Foundry Ops"]
    assert {i["ticker"] for i in body["impacts"]} == {"NVDA", "AMD", "AVGO", "QCOM"}
    # AAPL is filtered out because sector="Semiconductors".
    assert all(i["sector"] == "Semiconductors" for i in body["impacts"])


async def test_simulate_mixed_targets_reports_unresolved(sim_client) -> None:
    client, _sf = sim_client
    resp = await client.post(
        "/v1/simulate/shock",
        json={
            "hub_codes": ["INHYD", "NOPE-999"],
            "severity": "medium",
        },
        headers=API_HEADERS,
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["resolved_nodes"] == ["Hyderabad Pharma Corridor"]
    assert body["unresolved_targets"] == ["NOPE-999"]
    assert {i["ticker"] for i in body["impacts"]} == {"JNJ", "PFE", "LLY"}
