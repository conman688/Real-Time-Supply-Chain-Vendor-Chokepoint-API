"""Tests for the extended 18-ticker watchlist catalog and shared chokepoint blast radius."""

from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

from app.config import get_settings
from app.database import dispose_engine, get_session_factory, init_db
from app.main import create_app
from app.services.entity_resolver import resolve_entities_with_confidence
from app.services.watchlist_catalog import EXTENDED_SEC_CIKS, seed_extended_watchlist

API_HEADERS = {"X-API-Key": "test-secret-key"}


@pytest.fixture()
async def extended_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = tmp_path / "extended_watchlist.db"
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
        first_summary = await seed_extended_watchlist(session)
        second_summary = await seed_extended_watchlist(session)
        assert first_summary == second_summary

    app = create_app()
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client, first_summary

    await dispose_engine()
    get_settings.cache_clear()


def test_extended_sec_ciks_are_valid_10_digit_codes() -> None:
    assert len(EXTENDED_SEC_CIKS) == 18
    for ticker, cik in EXTENDED_SEC_CIKS.items():
        assert ticker.isupper()
        assert len(cik) == 10 and cik.isdigit(), f"Invalid CIK for {ticker}: {cik}"


async def test_extended_watchlist_counts_and_sector_discovery(extended_client) -> None:
    client, summary = extended_client
    assert summary["public_tickers"] == 18
    assert summary["logistics_nodes"] == 14

    public_resp = await client.get(
        "/v1/companies",
        params={"has_ticker": "true"},
        headers=API_HEADERS,
    )
    assert public_resp.status_code == 200
    assert public_resp.json()["count"] == 18

    pharma_resp = await client.get(
        "/v1/companies",
        params={"sector": "Pharmaceuticals"},
        headers=API_HEADERS,
    )
    assert pharma_resp.status_code == 200
    pharma_tickers = sorted(c["ticker"] for c in pharma_resp.json()["companies"] if c["ticker"])
    assert pharma_tickers == ["JNJ", "LLY", "PFE"]


async def test_shared_chokepoint_blast_radius_across_tickers(extended_client) -> None:
    client, _summary = extended_client

    # Kaohsiung typhoon alert (baseline seed) now ripples through shared TSMC Ops to 5 tickers.
    feed_resp = await client.get(
        "/v1/alerts/feed",
        params={"min_severity": "high"},
        headers=API_HEADERS,
    )
    assert feed_resp.status_code == 200
    kaohsiung_alert = next(
        a for a in feed_resp.json()["alerts"] if a["logistics_node"] == "Port of Kaohsiung"
    )
    assert kaohsiung_alert["affected_tickers"] == ["AAPL", "AMD", "AVGO", "NVDA", "QCOM"]

    # Inject a disruption at Port of Busan (alias "Busan") and verify 5 cloud/semi tickers light up.
    busan = await client.post(
        "/v1/ingest/webhook",
        json={
            "source": "korean_port_feed",
            "external_event_id": "krpus-typhoon-01",
            "logistics_node_name": "Busan",
            "severity": "critical",
            "summary": "Typhoon closed HBM container berths for 72 hours.",
        },
        headers=API_HEADERS,
    )
    assert busan.status_code == 201
    assert busan.json()["matched_node"] == "Port of Busan"

    # Inject a disruption at Hyderabad Pharma Corridor (alias "Genome Valley").
    pharma = await client.post(
        "/v1/ingest/webhook",
        json={
            "source": "india_grid_feed",
            "external_event_id": "inhyd-outage-01",
            "logistics_node_name": "Genome Valley",
            "severity": "high",
            "summary": "Industrial power feeder outage impacting API synthesis reactors.",
        },
        headers=API_HEADERS,
    )
    assert pharma.status_code == 201
    assert pharma.json()["matched_node"] == "Hyderabad Pharma Corridor"

    updated_feed = (await client.get("/v1/alerts/feed", headers=API_HEADERS)).json()["alerts"]
    by_node = {a["logistics_node"]: a for a in updated_feed}
    assert by_node["Port of Busan"]["affected_tickers"] == ["AMD", "AMZN", "GOOGL", "MSFT", "NVDA"]
    assert by_node["Hyderabad Pharma Corridor"]["affected_tickers"] == ["JNJ", "LLY", "PFE"]

    # Verify new entity_resolver aliases resolve cleanly.
    session_factory = get_session_factory()
    async with session_factory() as session:
        res_sg = await resolve_entities_with_confidence(
            session, logistics_node_name="Malacca Strait"
        )
        assert res_sg.node is not None and res_sg.node.name == "Port of Singapore"
        res_be = await resolve_entities_with_confidence(
            session, logistics_node_name="Antwerp-Bruges"
        )
        assert res_be.node is not None and res_be.node.name == "Port of Antwerp"
        res_us = await resolve_entities_with_confidence(
            session, logistics_node_name="Garden City Terminal"
        )
        assert res_us.node is not None and res_us.node.name == "Port of Savannah"

    # Roterdam ripple check across Automotive (TSLA, GM, F, RIVN).
    rot = await client.post(
        "/v1/ingest/webhook",
        json={
            "source": "eu_port_feed",
            "external_event_id": "nlrtm-strike-01",
            "logistics_node_name": "Maasvlakte II",
            "severity": "high",
            "summary": "Dockworker strike halting lithium hydroxide shipments.",
        },
        headers=API_HEADERS,
    )
    assert rot.status_code == 201
    rot_feed = (await client.get("/v1/alerts/feed", params={"sector": "Automotive"}, headers=API_HEADERS)).json()
    rot_alert = next(a for a in rot_feed["alerts"] if a["logistics_node"] == "Port of Rotterdam")
    assert rot_alert["affected_tickers"] == ["F", "GM", "RIVN", "TSLA"]
