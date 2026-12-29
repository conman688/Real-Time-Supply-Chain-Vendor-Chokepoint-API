"""Offline unit and integration tests for Phase 2 connectors, entity resolver, registry, and discovery routes."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select

from app.config import Settings, get_settings
from app.connectors import (
    BaseConnector,
    MockPortTrackerConnector,
    NWSWeatherAlertsConnector,
    SECEdgarFilingsConnector,
)
from app.database import dispose_engine, get_session_factory, init_db
from app.main import create_app
from app.models import Company, DisruptionEvent, LogisticsNode
from app.schemas import RawDisruptionPayload
from app.services.entity_resolver import (
    normalize_entity_name,
    resolve_entities_with_confidence,
)
from app.services.ingestion_mock import seed_mock_data
from app.services.live_ingestor import (
    CONNECTOR_REGISTRY,
    build_default_connectors,
    persist_disruption,
    resolve_entities,
    run_ingestion,
)

API_HEADERS = {"X-API-Key": "test-secret-key"}


@pytest.fixture()
async def isolated_db_session(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Provide an isolated, seeded async SQLite session without touching ./chokepoint.db."""
    db_file = tmp_path / "test_connectors_resolver.db"
    monkeypatch.setenv("DATABASE_URL", f"sqlite+aiosqlite:///{db_file}")
    monkeypatch.setenv("API_KEY", "test-secret-key")
    monkeypatch.setenv("AUTO_SEED_MOCK_DATA", "true")
    monkeypatch.setenv("LIVE_INGESTION_ENABLED", "false")
    monkeypatch.setenv("ENABLED_CONNECTORS", "mock_port_tracker")
    get_settings.cache_clear()
    await dispose_engine()

    await init_db()
    session_factory = get_session_factory()
    async with session_factory() as session:
        await seed_mock_data(session, only_if_empty=True)
        yield session

    await dispose_engine()
    get_settings.cache_clear()


@pytest.fixture()
async def api_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Spin up an isolated temporary SQLite database and seeded FastAPI AsyncClient."""
    db_file = tmp_path / "test_connectors_api.db"
    monkeypatch.setenv("DATABASE_URL", f"sqlite+aiosqlite:///{db_file}")
    monkeypatch.setenv("API_KEY", "test-secret-key")
    monkeypatch.setenv("AUTO_SEED_MOCK_DATA", "true")
    monkeypatch.setenv("LIVE_INGESTION_ENABLED", "false")
    monkeypatch.setenv("ENABLED_CONNECTORS", "mock_port_tracker")
    get_settings.cache_clear()
    await dispose_engine()

    await init_db()
    session_factory = get_session_factory()
    async with session_factory() as session:
        await seed_mock_data(session, only_if_empty=True)

    app = create_app()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        yield client

    await dispose_engine()
    get_settings.cache_clear()


# ---------------------------------------------------------------------------
# 1. Entity Resolver Tests
# ---------------------------------------------------------------------------


def test_normalize_entity_name_strips_suffixes_and_punctuation() -> None:
    assert normalize_entity_name("Hsinchu Specialty Chemicals Ltd.") == "hsinchu specialty chemicals"
    assert normalize_entity_name("Tesla, Inc.") == "tesla"
    assert normalize_entity_name("Austin RF Front-End Systems LLC") == "austin rf front end systems"
    assert normalize_entity_name("Nagoya SiC Inverter Components KK") == "nagoya sic inverter components"
    assert normalize_entity_name("Atacama Lithium Refining Corp.") == "atacama lithium refining"
    assert normalize_entity_name("   ") == ""
    # All-suffix fallback must retain the cleaned tokens rather than returning empty string.
    assert normalize_entity_name("Ltd. Inc.") == "ltd inc"


async def test_resolve_entities_exact_normalized_and_alias(isolated_db_session) -> None:
    # Exact hub_code & ticker (case-insensitive)
    exact_code_res = await resolve_entities_with_confidence(
        isolated_db_session,
        hub_code="uslax",
        ticker="nvda",
    )
    assert exact_code_res.node is not None
    assert exact_code_res.node.name == "Port of Los Angeles"
    assert exact_code_res.node_confidence == 1.0
    assert exact_code_res.node_match_method == "hub_code"

    assert exact_code_res.company is not None
    assert exact_code_res.company.name == "NVIDIA Corporation"
    assert exact_code_res.company_confidence == 1.0
    assert exact_code_res.company_match_method == "ticker"

    # Normalized legal-suffix match (0.96)
    norm_res = await resolve_entities_with_confidence(
        isolated_db_session,
        company_name="Hsinchu Specialty Chemicals Corp.",
    )
    assert norm_res.company is not None
    assert norm_res.company.name == "Hsinchu Specialty Chemicals Ltd."
    assert norm_res.company_confidence == 0.96
    assert norm_res.company_match_method == "normalized_name"

    # Alias resolution (0.93)
    la_alias_res = await resolve_entities_with_confidence(
        isolated_db_session,
        logistics_node_name="Port of LA",
        company_name="TSMC Foundry",
    )
    assert la_alias_res.node is not None
    assert la_alias_res.node.name == "Port of Los Angeles"
    assert la_alias_res.node_confidence == 0.93
    assert la_alias_res.node_match_method == "alias"

    assert la_alias_res.company is not None
    assert la_alias_res.company.name == "Taiwan Semiconductor Manufacturing Foundry Ops"
    assert la_alias_res.company_confidence == 0.93
    assert la_alias_res.company_match_method == "alias"

    rtm_alias_res = await resolve_entities_with_confidence(
        isolated_db_session,
        logistics_node_name="Maasvlakte II",
    )
    assert rtm_alias_res.node is not None
    assert rtm_alias_res.node.name == "Port of Rotterdam"
    assert rtm_alias_res.node_confidence == 0.93
    assert rtm_alias_res.node_match_method == "alias"

    # live_ingestor.resolve_entities delegates cleanly and returns (node, company) tuple
    delegated_node, delegated_company = await resolve_entities(
        isolated_db_session,
        logistics_node_name="Maasvlakte II",
        company_name="TSMC Foundry",
    )
    assert delegated_node is not None and delegated_node.name == "Port of Rotterdam"
    assert (
        delegated_company is not None
        and delegated_company.name == "Taiwan Semiconductor Manufacturing Foundry Ops"
    )


async def test_resolve_entities_fuzzy_match_and_threshold_rejection(isolated_db_session) -> None:
    # Fuzzy typo match above default 0.80 threshold
    fuzzy_res = await resolve_entities_with_confidence(
        isolated_db_session,
        logistics_node_name="Port of Rotterdan",
        company_name="Atacama Lithium Refinng",
        free_text=None,
    )
    assert fuzzy_res.node is not None
    assert fuzzy_res.node.name == "Port of Rotterdam"
    assert fuzzy_res.node_match_method == "fuzzy"
    assert 0.80 <= fuzzy_res.node_confidence < 1.0

    assert fuzzy_res.company is not None
    assert fuzzy_res.company.name == "Atacama Lithium Refining Corp."
    assert fuzzy_res.company_match_method == "fuzzy"
    assert 0.80 <= fuzzy_res.company_confidence < 1.0

    # Delegation via live_ingestor.resolve_entities also resolves fuzzy typos
    del_node, del_comp = await resolve_entities(
        isolated_db_session,
        logistics_node_name="Port of Rotterdan",
        company_name="Atacama Lithium Refinng",
    )
    assert del_node is not None and del_node.name == "Port of Rotterdam"
    assert del_comp is not None and del_comp.name == "Atacama Lithium Refining Corp."

    # Unrelated strings must be rejected (with free_text=None and with unrelated free_text)
    for free_text_val in (None, "Local bakery truck delayed by morning traffic"):
        miss_res = await resolve_entities_with_confidence(
            isolated_db_session,
            logistics_node_name="Antarctica Ice Station",
            company_name="Acme Quantum Widgets LLC",
            free_text=free_text_val,
        )
        assert miss_res.node is None
        assert miss_res.company is None
        assert miss_res.node_confidence == 0.0
        assert miss_res.company_confidence == 0.0
        assert miss_res.node_match_method is None
        assert miss_res.company_match_method is None

    # Strict fuzzy_threshold=0.98 rejects minor typos
    strict_res = await resolve_entities_with_confidence(
        isolated_db_session,
        logistics_node_name="Port of Rotterdan",
        free_text=None,
        fuzzy_threshold=0.98,
    )
    assert strict_res.node is None
    assert strict_res.node_confidence == 0.0
    assert strict_res.node_match_method is None

    # Free-text alias fallback resolves when explicit fields are absent
    text_res = await resolve_entities_with_confidence(
        isolated_db_session,
        free_text="Power substation trip across Austin substation feeding fab",
    )
    assert text_res.node is not None
    assert text_res.node.name == "ERCOT Central Grid"
    assert text_res.node_match_method == "text_alias"
    assert text_res.node_confidence == 0.85


# ---------------------------------------------------------------------------
# 2. NWSWeatherAlertsConnector Tests
# ---------------------------------------------------------------------------


async def test_nws_connector_headers_nodes_filtering_and_severity_mapping() -> None:
    expected_ua = "TestChokepointAgent/1.0 (qa@example.com)"
    settings = Settings(http_user_agent=expected_ua)
    seen_points: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["user-agent"] == expected_ua
        assert request.headers["accept"] == "application/geo+json"
        point = request.url.params.get("point", "")
        seen_points.append(point)

        if point == "33.7361,-118.2630":
            return httpx.Response(
                200,
                json={
                    "type": "FeatureCollection",
                    "features": [
                        {
                            "id": "https://api.weather.gov/alerts/urn:oid:nws-la-extreme",
                            "properties": {
                                "id": "urn:oid:nws-la-extreme",
                                "status": "Actual",
                                "messageType": "Alert",
                                "severity": "Extreme",
                                "event": "Coastal Flood Warning",
                                "headline": "Coastal Flood Warning for San Pedro Bay",
                                "description": "Major terminal inundation expected.",
                                "areaDesc": "Los Angeles County Coast",
                                "sent": "2026-12-28T14:00:00Z",
                            },
                        },
                        {
                            "properties": {
                                "id": "urn:oid:nws-la-severe",
                                "status": "Actual",
                                "messageType": "Update",
                                "severity": "Severe",
                                "event": "High Wind Warning",
                                "headline": "High Wind Warning affecting crane operations",
                                "sent": "2026-12-28T14:05:00Z",
                            }
                        },
                        {
                            "properties": {
                                "id": "urn:oid:nws-la-test-skip",
                                "status": "Test",
                                "messageType": "Alert",
                                "severity": "Extreme",
                                "event": "Test Tsunami Warning",
                                "headline": "This test alert must be filtered out",
                                "sent": "2026-12-28T14:10:00Z",
                            }
                        },
                        {
                            "properties": {
                                "id": "urn:oid:nws-la-cancel-skip",
                                "status": "Actual",
                                "messageType": "Cancel",
                                "severity": "Extreme",
                                "event": "Gale Warning",
                                "headline": "Cancelled alert must be skipped",
                                "sent": "2026-12-28T14:15:00Z",
                            }
                        },
                    ],
                },
            )

        if point == "30.2672,-97.7431":
            return httpx.Response(
                200,
                json={
                    "type": "FeatureCollection",
                    "features": [
                        {
                            "properties": {
                                "id": "urn:oid:nws-ercot-moderate",
                                "status": "Actual",
                                "messageType": "Alert",
                                "severity": "Moderate",
                                "event": "Ice Storm Watch",
                                "headline": "Ice accumulation possible near Austin grid corridor",
                                "sent": "2026-12-28T14:20:00-06:00",
                            }
                        },
                        {
                            "properties": {
                                "id": "urn:oid:nws-ercot-minor",
                                "status": "Actual",
                                "messageType": "Alert",
                                "severity": "Minor",
                                "event": "Wind Advisory",
                                "headline": "Gusty winds across central Texas",
                                "sent": "2026-12-28T14:25:00Z",
                            }
                        },
                        {
                            "properties": {
                                "id": "urn:oid:nws-ercot-unknown",
                                "status": "Actual",
                                "messageType": "Alert",
                                "severity": "Unknown",
                                "event": "Special Weather Statement",
                                "headline": "Unclassified weather statement",
                                "sent": "2026-12-28T14:30:00Z",
                            }
                        },
                        {
                            "properties": {
                                "id": "urn:oid:nws-ercot-ack-skip",
                                "status": "Actual",
                                "messageType": "Ack",
                                "severity": "Severe",
                                "event": "Severe Thunderstorm Warning",
                                "headline": "Ack message must be skipped",
                            }
                        },
                        {
                            "properties": {
                                "id": "urn:oid:nws-ercot-err-skip",
                                "status": "Actual",
                                "messageType": "Error",
                                "severity": "Extreme",
                                "event": "Tornado Warning",
                                "headline": "Error message must be skipped",
                            }
                        },
                    ],
                },
            )

        raise AssertionError(f"Unexpected NWS point requested: {point}")

    connector = NWSWeatherAlertsConnector(
        transport=httpx.MockTransport(handler),
        settings=settings,
    )
    events = await connector.fetch_events()

    assert seen_points == ["33.7361,-118.2630", "30.2672,-97.7431"]
    assert len(events) == 5

    by_id = {ev.external_event_id: ev for ev in events}
    assert set(by_id.keys()) == {
        "urn:oid:nws-la-extreme",
        "urn:oid:nws-la-severe",
        "urn:oid:nws-ercot-moderate",
        "urn:oid:nws-ercot-minor",
        "urn:oid:nws-ercot-unknown",
    }

    assert by_id["urn:oid:nws-la-extreme"].severity == "critical"
    assert by_id["urn:oid:nws-la-extreme"].logistics_node_name == "Port of Los Angeles"
    assert by_id["urn:oid:nws-la-extreme"].hub_code == "USLAX"
    assert by_id["urn:oid:nws-la-extreme"].event_type == "coastal_flood_warning"

    assert by_id["urn:oid:nws-la-severe"].severity == "high"
    assert by_id["urn:oid:nws-ercot-moderate"].severity == "medium"
    assert by_id["urn:oid:nws-ercot-moderate"].logistics_node_name == "ERCOT Central Grid"
    assert by_id["urn:oid:nws-ercot-moderate"].hub_code == "ERCOT-C"
    assert by_id["urn:oid:nws-ercot-moderate"].detected_at == datetime(
        2026, 12, 28, 20, 20, 0, tzinfo=timezone.utc
    )
    assert by_id["urn:oid:nws-ercot-minor"].severity == "low"
    assert by_id["urn:oid:nws-ercot-unknown"].severity == "low"

    for ev in events:
        assert ev.source == "nws_weather_alerts"
        assert {"nws_severity", "nws_event", "message_type", "point"} <= set(ev.metrics.keys())
        assert "dwell_days" not in ev.metrics
        assert "unplanned_outage" not in ev.metrics


async def test_nws_connector_event_id_cap_missing_id_dedup_and_503_resilience() -> None:
    long_id = "urn:oid:2.49.0.1.840.0." + ("x" * 180)
    shared_id = "urn:oid:shared-cross-node-alert"

    def dedup_and_bounds_handler(request: httpx.Request) -> httpx.Response:
        point = request.url.params.get("point", "")
        if point == "33.7361,-118.2630":
            return httpx.Response(
                200,
                json={
                    "features": [
                        {
                            "properties": {
                                "id": long_id,
                                "status": "Actual",
                                "messageType": "Alert",
                                "severity": "Severe",
                                "event": "Storm Surge Warning",
                                "headline": "Oversized ID alert",
                                "sent": "2026-12-28T15:00:00Z",
                            }
                        },
                        {
                            "properties": {
                                "status": "Actual",
                                "messageType": "Alert",
                                "severity": "Moderate",
                                "event": "Dense Fog Advisory",
                                "headline": "Missing ID alert",
                                "areaDesc": "Los Angeles Harbor",
                                "sent": "2026-12-28T15:05:00Z",
                            }
                        },
                        {
                            "properties": {
                                "id": shared_id,
                                "status": "Actual",
                                "messageType": "Alert",
                                "severity": "Minor",
                                "event": "Wind Advisory",
                                "headline": "Shared alert first seen at LA",
                                "sent": "2026-12-28T15:10:00Z",
                            }
                        },
                    ]
                },
            )
        return httpx.Response(
            200,
            json={
                "features": [
                    {
                        "properties": {
                            "id": shared_id,
                            "status": "Actual",
                            "messageType": "Alert",
                            "severity": "Minor",
                            "event": "Wind Advisory",
                            "headline": "Duplicate shared alert on ERCOT",
                            "sent": "2026-12-28T15:10:00Z",
                        }
                    }
                ]
            },
        )

    connector = NWSWeatherAlertsConnector(
        transport=httpx.MockTransport(dedup_and_bounds_handler),
        settings=Settings(),
    )
    events = await connector.fetch_events()

    assert len(events) == 3
    capped_event = events[0]
    assert capped_event.external_event_id is not None
    assert len(capped_event.external_event_id) == 160
    assert re.fullmatch(r".+-[0-9a-f]{32}", capped_event.external_event_id)

    fallback_event = events[1]
    assert fallback_event.external_event_id is not None
    assert fallback_event.external_event_id.startswith("nws-uslax-")
    assert len(fallback_event.external_event_id) <= 160

    assert sum(1 for ev in events if ev.external_event_id == shared_id) == 1

    # Per-node HTTP 503 resilience: first node fails, second node still succeeds.
    def partial_503_handler(request: httpx.Request) -> httpx.Response:
        point = request.url.params.get("point", "")
        if point == "33.7361,-118.2630":
            return httpx.Response(503, json={"detail": "NWS upstream unavailable"})
        return httpx.Response(
            200,
            json={
                "features": [
                    {
                        "properties": {
                            "id": "urn:oid:ercot-survives-503",
                            "status": "Actual",
                            "messageType": "Alert",
                            "severity": "Severe",
                            "event": "Extreme Cold Warning",
                            "headline": "Grid freeze warning survives first-node 503",
                            "sent": "2026-12-28T16:00:00Z",
                        }
                    }
                ]
            },
        )

    resilient_connector = NWSWeatherAlertsConnector(
        transport=httpx.MockTransport(partial_503_handler),
        settings=Settings(),
    )
    resilient_events = await resilient_connector.fetch_events()
    assert len(resilient_events) == 1
    assert resilient_events[0].external_event_id == "urn:oid:ercot-survives-503"
    assert resilient_events[0].hub_code == "ERCOT-C"
    assert resilient_events[0].severity == "high"


# ---------------------------------------------------------------------------
# 3. SECEdgarFilingsConnector Tests
# ---------------------------------------------------------------------------


def _build_sec_submissions_payload(
    *,
    company_name: str,
    rows: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "name": company_name,
        "filings": {
            "recent": {
                "accessionNumber": [r["accessionNumber"] for r in rows],
                "filingDate": [r["filingDate"] for r in rows],
                "form": [r["form"] for r in rows],
                "items": [r["items"] for r in rows],
                "primaryDocument": [r["primaryDocument"] for r in rows],
                "primaryDocDescription": [r["primaryDocDescription"] for r in rows],
            }
        },
    }


async def test_sec_connector_headers_cik_padding_url_construction_and_cap() -> None:
    expected_ua = "TestSecAgent/1.0 (sec-qa@example.com)"
    settings = Settings(sec_user_agent=expected_ua, sec_max_filings_per_ticker=6)
    requested_urls: list[str] = []

    rows = [
        # Non-target form "4" must be skipped WITHOUT consuming the cap of 6.
        {
            "accessionNumber": "0001045810-26-000001",
            "filingDate": "2026-12-28",
            "form": "4",
            "items": [],
            "primaryDocument": "form4.xml",
            "primaryDocDescription": "Statement of changes in beneficial ownership",
        },
        {
            "accessionNumber": "0001045810-26-000002",
            "filingDate": "2026-12-27",
            "form": "8-K",
            "items": ["1.02", "9.01"],
            "primaryDocument": "nvda-20261227.htm",
            "primaryDocDescription": "Termination of Material Definitive Agreement",
        },
        {
            "accessionNumber": "0001045810-26-000003",
            "filingDate": "2026-12-26",
            "form": "4",
            "items": [],
            "primaryDocument": "form4_b.xml",
            "primaryDocDescription": "Insider transaction",
        },
        {
            "accessionNumber": "0001045810-26-000004",
            "filingDate": "2026-12-25",
            "form": "8-K",
            "items": ["1.01"],
            "primaryDocument": "",
            "primaryDocDescription": "Entry into Material Definitive Agreement",
        },
        {
            "accessionNumber": "0001045810-26-000005",
            "filingDate": "2026-12-24",
            "form": "10-Q",
            "items": [],
            "primaryDocument": "nvda-10q.htm",
            "primaryDocDescription": "Quarterly report noting wafer shortage",
        },
        {
            "accessionNumber": "0001045810-26-000006",
            "filingDate": "2026-12-23",
            "form": "10-K",
            "items": [],
            "primaryDocument": "nvda-10k.htm",
            "primaryDocDescription": "Annual Report",
        },
        {
            "accessionNumber": "0001045810-26-000007",
            "filingDate": "2026-12-22",
            "form": "8-K",
            "items": ["5.02"],
            "primaryDocument": "nvda-502.htm",
            "primaryDocDescription": "Departure of Directors",
        },
        {
            "accessionNumber": "0001045810-26-000008",
            "filingDate": "2026-12-21",
            "form": "8-K",
            "items": ["8.01"],
            "primaryDocument": "nvda-801.htm",
            "primaryDocDescription": "Other Events",
        },
        # 7th target filing — must be excluded by sec_max_filings_per_ticker=6
        {
            "accessionNumber": "0001045810-26-000009",
            "filingDate": "2026-12-20",
            "form": "8-K",
            "items": ["2.05"],
            "primaryDocument": "nvda-excluded.htm",
            "primaryDocDescription": "Beyond cap",
        },
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["user-agent"] == expected_ua
        assert request.headers["accept"] == "application/json"
        requested_urls.append(str(request.url))
        return httpx.Response(
            200,
            json=_build_sec_submissions_payload(company_name="NVIDIA CORP", rows=rows),
        )

    connector = SECEdgarFilingsConnector(
        ciks={"NVDA": "1045810"},
        transport=httpx.MockTransport(handler),
        settings=settings,
        min_request_interval_seconds=0.0,
    )
    events = await connector.fetch_events()

    assert requested_urls == ["https://data.sec.gov/submissions/CIK0001045810.json"]
    assert len(events) == 6
    emitted_ids = [ev.external_event_id for ev in events]
    assert emitted_ids == [
        "0001045810-26-000002",
        "0001045810-26-000004",
        "0001045810-26-000005",
        "0001045810-26-000006",
        "0001045810-26-000007",
        "0001045810-26-000008",
    ]

    # Direct filing URL strips leading zeros from CIK and dashes from accessionNumber
    assert (
        events[0].raw_payload["filing_url"]
        == "https://www.sec.gov/Archives/edgar/data/1045810/000104581026000002/nvda-20261227.htm"
    )
    # Empty primaryDocument falls back to directory URL
    assert (
        events[1].raw_payload["filing_url"]
        == "https://www.sec.gov/Archives/edgar/data/1045810/000104581026000004/"
    )
    assert events[0].company_name == "NVIDIA CORP"
    assert events[0].ticker == "NVDA"
    assert "dwell_days" not in events[0].metrics
    assert "unplanned_outage" not in events[0].metrics


async def test_sec_connector_item_severity_and_keyword_escalation() -> None:
    settings = Settings(sec_max_filings_per_ticker=20)
    rows = [
        {
            "accessionNumber": "0000320193-26-000101",
            "filingDate": "2026-12-28",
            "form": "8-K",
            "items": ["1.02", "9.01"],
            "primaryDocument": "aapl-102.htm",
            "primaryDocDescription": "8-K Item 1.02",
        },
        {
            "accessionNumber": "0000320193-26-000102",
            "filingDate": "2026-12-27",
            "form": "8-K",
            "items": "2.05",
            "primaryDocument": "aapl-205.htm",
            "primaryDocDescription": "8-K Item 2.05",
        },
        {
            "accessionNumber": "0000320193-26-000103",
            "filingDate": "2026-12-26",
            "form": "8-K",
            "items": ["4.02"],
            "primaryDocument": "aapl-402.htm",
            "primaryDocDescription": "8-K Item 4.02",
        },
        {
            "accessionNumber": "0000320193-26-000104",
            "filingDate": "2026-12-25",
            "form": "8-K",
            "items": ["1.01"],
            "primaryDocument": "aapl-101.htm",
            "primaryDocDescription": "8-K Item 1.01",
        },
        {
            "accessionNumber": "0000320193-26-000105",
            "filingDate": "2026-12-24",
            "form": "8-K",
            "items": ["2.06"],
            "primaryDocument": "aapl-206.htm",
            "primaryDocDescription": "8-K Item 2.06",
        },
        {
            "accessionNumber": "0000320193-26-000106",
            "filingDate": "2026-12-23",
            "form": "8-K",
            "items": ["8.01"],
            "primaryDocument": "aapl-801.htm",
            "primaryDocDescription": "8-K Item 8.01",
        },
        {
            "accessionNumber": "0000320193-26-000107",
            "filingDate": "2026-12-22",
            "form": "8-K",
            "items": ["5.02"],
            "primaryDocument": "aapl-502.htm",
            "primaryDocDescription": "8-K Item 5.02",
        },
        {
            "accessionNumber": "0000320193-26-000108",
            "filingDate": "2026-12-21",
            "form": "10-K",
            "items": [],
            "primaryDocument": "aapl-10k.htm",
            "primaryDocDescription": "Annual Report on Form 10-K",
        },
        {
            "accessionNumber": "0000320193-26-000109",
            "filingDate": "2026-12-20",
            "form": "10-Q",
            "items": ["1.02", "2.05"],
            "primaryDocument": "aapl-10q-kw.htm",
            "primaryDocDescription": "Quarterly Report discussing foundry shortage, export control, and items 1.02 / 2.05",
        },
    ]

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=_build_sec_submissions_payload(company_name="Apple Inc.", rows=rows),
        )

    connector = SECEdgarFilingsConnector(
        ciks={"AAPL": "0000320193"},
        transport=httpx.MockTransport(handler),
        settings=settings,
        min_request_interval_seconds=0.0,
    )
    events = await connector.fetch_events()
    by_id = {ev.external_event_id: ev for ev in events}

    assert by_id["0000320193-26-000101"].severity == "high"
    assert by_id["0000320193-26-000102"].severity == "high"
    assert by_id["0000320193-26-000103"].severity == "high"

    assert by_id["0000320193-26-000104"].severity == "medium"
    assert by_id["0000320193-26-000105"].severity == "medium"
    assert by_id["0000320193-26-000106"].severity == "medium"

    assert by_id["0000320193-26-000107"].severity == "low"

    ten_k = by_id["0000320193-26-000108"]
    assert ten_k.severity == "low"
    assert ten_k.metrics["matched_keywords"] == []

    # 10-Q escalates to medium on supply-chain keywords, NEVER high even if "1.02"/"2.05" appear
    ten_q = by_id["0000320193-26-000109"]
    assert ten_q.severity == "medium"
    assert set(ten_q.metrics["matched_keywords"]) >= {"shortage", "export control", "foundry"}


async def test_sec_connector_idempotent_dedup_on_accession_number(isolated_db_session) -> None:
    cfg = Settings(
        sec_user_agent="TestSecDedup/1.0 (dedup@example.com)",
        sec_max_filings_per_ticker=5,
    )

    payloads_by_cik = {
        "CIK0001045810.json": _build_sec_submissions_payload(
            company_name="NVIDIA Corporation",
            rows=[
                {
                    "accessionNumber": "0001045810-26-900001",
                    "filingDate": "2026-12-28",
                    "form": "8-K",
                    "items": ["1.02"],
                    "primaryDocument": "nvda-8k.htm",
                    "primaryDocDescription": "Supplier agreement termination",
                }
            ],
        ),
        "CIK0000320193.json": _build_sec_submissions_payload(
            company_name="Apple Inc.",
            rows=[
                {
                    "accessionNumber": "0000320193-26-900002",
                    "filingDate": "2026-12-28",
                    "form": "10-Q",
                    "items": [],
                    "primaryDocument": "aapl-10q.htm",
                    "primaryDocDescription": "Quarterly risk note on port congestion",
                }
            ],
        ),
        "CIK0001318605.json": _build_sec_submissions_payload(
            company_name="Tesla, Inc.",
            rows=[
                {
                    "accessionNumber": "0001318605-26-900003",
                    "filingDate": "2026-12-28",
                    "form": "10-K",
                    "items": [],
                    "primaryDocument": "tsla-10k.htm",
                    "primaryDocDescription": "Annual Report",
                }
            ],
        ),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["user-agent"] == cfg.sec_user_agent
        filename = request.url.path.rsplit("/", 1)[-1]
        return httpx.Response(200, json=payloads_by_cik[filename])

    connector = SECEdgarFilingsConnector(
        transport=httpx.MockTransport(handler),
        settings=cfg,
        min_request_interval_seconds=0.0,
    )

    initial_count = await isolated_db_session.scalar(select(func.count(DisruptionEvent.id)))
    assert initial_count == 2  # Seeded baseline

    first_runs = await run_ingestion(isolated_db_session, connectors=[connector], settings=cfg)
    assert len(first_runs) == 1
    assert first_runs[0].status == "success"
    assert first_runs[0].records_fetched == 3
    assert first_runs[0].disruptions_ingested == 3

    after_first_count = await isolated_db_session.scalar(select(func.count(DisruptionEvent.id)))
    assert after_first_count == initial_count + 3

    sec_events = list(
        (
            await isolated_db_session.execute(
                select(DisruptionEvent).where(DisruptionEvent.source == "sec_edgar_filings")
            )
        )
        .scalars()
        .all()
    )
    assert len(sec_events) == 3
    severities_by_acc = {ev.external_event_id: ev.severity for ev in sec_events}
    assert severities_by_acc == {
        "0001045810-26-900001": "high",
        "0000320193-26-900002": "medium",
        "0001318605-26-900003": "low",
    }
    assert all(ev.affected_company_id is not None for ev in sec_events)

    # Re-running ingestion with identical accessionNumbers must ingest 0 new rows.
    second_runs = await run_ingestion(isolated_db_session, connectors=[connector], settings=cfg)
    assert second_runs[0].status == "success"
    assert second_runs[0].records_fetched == 3
    assert second_runs[0].disruptions_ingested == 0

    after_second_count = await isolated_db_session.scalar(select(func.count(DisruptionEvent.id)))
    assert after_second_count == after_first_count

    # Direct persist_disruption check on (source, external_event_id)
    direct_payload = RawDisruptionPayload(
        source="sec_edgar_filings",
        external_event_id="0001045810-26-900999",
        event_type="sec_8k_filing",
        summary="NVDA Form 8-K Item 2.05 restructuring costs",
        severity="high",
        ticker="NVDA",
        detected_at=datetime(2026, 12, 28, 18, 0, 0, tzinfo=timezone.utc),
    )
    ev1, created1 = await persist_disruption(
        isolated_db_session,
        payload=direct_payload,
        severity="high",
    )
    ev2, created2 = await persist_disruption(
        isolated_db_session,
        payload=direct_payload,
        severity="high",
    )
    assert created1 is True
    assert created2 is False
    assert ev2.id == ev1.id


# ---------------------------------------------------------------------------
# 4. CONNECTOR_REGISTRY & build_default_connectors Tests
# ---------------------------------------------------------------------------


def test_connector_registry_exports_and_class_identity() -> None:
    from app.connectors import (
        ERCOTGridStatusConnector,
        EliaGridCongestionConnector,
        TWPortKaohsiungConnector,
        USGSEarthquakesConnector,
        USPortDwellConnector,
    )

    assert set(CONNECTOR_REGISTRY.keys()) == {
        "mock_port_tracker",
        "nws_weather_alerts",
        "sec_edgar_filings",
        "ercot_grid_status",
        "usgs_earthquakes",
        "us_port_dwell",
        "twport_kaohsiung",
        "elia_grid_congestion",
    }
    assert CONNECTOR_REGISTRY["mock_port_tracker"] is MockPortTrackerConnector
    assert CONNECTOR_REGISTRY["nws_weather_alerts"] is NWSWeatherAlertsConnector
    assert CONNECTOR_REGISTRY["sec_edgar_filings"] is SECEdgarFilingsConnector
    assert CONNECTOR_REGISTRY["ercot_grid_status"] is ERCOTGridStatusConnector
    assert CONNECTOR_REGISTRY["usgs_earthquakes"] is USGSEarthquakesConnector
    assert CONNECTOR_REGISTRY["us_port_dwell"] is USPortDwellConnector
    assert CONNECTOR_REGISTRY["twport_kaohsiung"] is TWPortKaohsiungConnector
    assert CONNECTOR_REGISTRY["elia_grid_congestion"] is EliaGridCongestionConnector
    for cls in CONNECTOR_REGISTRY.values():
        assert issubclass(cls, BaseConnector)


def test_build_default_connectors_selection_dedup_settings_and_errors() -> None:
    default_connectors = build_default_connectors(settings=Settings())
    assert len(default_connectors) == 1
    assert isinstance(default_connectors[0], MockPortTrackerConnector)

    custom_settings = Settings(
        enabled_connectors="mock_port_tracker, nws_weather_alerts, sec_edgar_filings, nws_weather_alerts",
        http_user_agent="CustomHTTP/2.0 (ops@example.com)",
        sec_user_agent="CustomSEC/2.0 (sec@example.com)",
    )
    from_settings = build_default_connectors(settings=custom_settings)
    assert [type(c) for c in from_settings] == [
        MockPortTrackerConnector,
        NWSWeatherAlertsConnector,
        SECEdgarFilingsConnector,
    ]
    assert from_settings[1]._settings is custom_settings
    assert from_settings[2]._settings is custom_settings

    # Explicit connector_names overrides enabled_connectors, deduplicates, preserves order
    overridden = build_default_connectors(
        settings=custom_settings,
        connector_names=["sec_edgar_filings", "nws_weather_alerts", "sec_edgar_filings", "  "],
    )
    assert [type(c) for c in overridden] == [
        SECEdgarFilingsConnector,
        NWSWeatherAlertsConnector,
    ]
    assert overridden[0]._settings is custom_settings
    assert overridden[1]._settings is custom_settings

    assert build_default_connectors(settings=custom_settings, connector_names=[]) == []

    with pytest.raises(ValueError, match="Unknown connector 'nonexistent_connector'"):
        build_default_connectors(connector_names=["nonexistent_connector"])

    with pytest.raises(ValueError, match="Unknown connector 'bad_key'"):
        build_default_connectors(settings=Settings(enabled_connectors="mock_port_tracker,bad_key"))


# ---------------------------------------------------------------------------
# 5. Discovery API (/v1/companies, /v1/nodes) & Fuzzy Webhook End-to-End Tests
# ---------------------------------------------------------------------------


async def test_discovery_companies_auth_shape_and_filters(api_client: AsyncClient) -> None:
    assert (await api_client.get("/v1/companies")).status_code == 401
    assert (
        await api_client.get("/v1/companies", headers={"X-API-Key": "wrong-key"})
    ).status_code == 401

    all_resp = await api_client.get("/v1/companies", headers=API_HEADERS)
    assert all_resp.status_code == 200
    all_data = all_resp.json()
    assert set(all_data.keys()) == {"count", "companies"}
    assert all_data["count"] == 12
    assert len(all_data["companies"]) == 12

    expected_keys = {"id", "ticker", "name", "entity_type", "sector", "country", "primary_node"}
    for item in all_data["companies"]:
        assert set(item.keys()) == expected_keys

    by_name = {c["name"]: c for c in all_data["companies"]}
    assert by_name["NVIDIA Corporation"]["ticker"] == "NVDA"
    assert by_name["NVIDIA Corporation"]["entity_type"] == "public_company"
    assert by_name["NVIDIA Corporation"]["primary_node"] is None
    assert by_name["Taiwan Semiconductor Manufacturing Foundry Ops"]["ticker"] is None
    assert (
        by_name["Taiwan Semiconductor Manufacturing Foundry Ops"]["primary_node"]
        == "Hsinchu Science Park"
    )

    pub_resp = await api_client.get(
        "/v1/companies",
        params={"entity_type": "PUBLIC_COMPANY"},
        headers=API_HEADERS,
    )
    assert pub_resp.status_code == 200
    assert pub_resp.json()["count"] == 3
    assert {c["ticker"] for c in pub_resp.json()["companies"]} == {"NVDA", "AAPL", "TSLA"}

    priv_resp = await api_client.get(
        "/v1/companies",
        params={"entity_type": "private_supplier"},
        headers=API_HEADERS,
    )
    assert priv_resp.status_code == 200
    assert priv_resp.json()["count"] == 9
    assert all(c["ticker"] is None for c in priv_resp.json()["companies"])

    semi_resp = await api_client.get(
        "/v1/companies",
        params={"sector": "semiconductors"},
        headers=API_HEADERS,
    )
    assert semi_resp.status_code == 200
    assert semi_resp.json()["count"] == 4

    has_ticker_true = await api_client.get(
        "/v1/companies",
        params={"has_ticker": "true"},
        headers=API_HEADERS,
    )
    assert has_ticker_true.status_code == 200
    assert has_ticker_true.json()["count"] == 3
    assert all(c["ticker"] is not None for c in has_ticker_true.json()["companies"])

    has_ticker_false = await api_client.get(
        "/v1/companies",
        params={"has_ticker": "false"},
        headers=API_HEADERS,
    )
    assert has_ticker_false.status_code == 200
    assert has_ticker_false.json()["count"] == 9
    assert all(c["ticker"] is None for c in has_ticker_false.json()["companies"])

    combined_resp = await api_client.get(
        "/v1/companies",
        params={"sector": "Automotive", "has_ticker": "false"},
        headers=API_HEADERS,
    )
    assert combined_resp.status_code == 200
    assert combined_resp.json()["count"] == 3
    assert {c["name"] for c in combined_resp.json()["companies"]} == {
        "Fremont Battery Pack Integrations",
        "Atacama Lithium Refining Corp.",
        "Nagoya SiC Inverter Components KK",
    }


async def test_discovery_nodes_auth_shape_filters_and_dynamic_counts(
    api_client: AsyncClient,
) -> None:
    assert (await api_client.get("/v1/nodes")).status_code == 401
    assert (
        await api_client.get("/v1/nodes", headers={"X-API-Key": "wrong-key"})
    ).status_code == 401

    all_resp = await api_client.get("/v1/nodes", headers=API_HEADERS)
    assert all_resp.status_code == 200
    all_data = all_resp.json()
    assert set(all_data.keys()) == {"count", "nodes"}
    assert all_data["count"] == 8
    assert len(all_data["nodes"]) == 8

    expected_keys = {
        "id",
        "name",
        "node_type",
        "country",
        "hub_code",
        "region",
        "active_disruptions_count",
        "linked_companies_count",
    }
    for node in all_data["nodes"]:
        assert set(node.keys()) == expected_keys

    by_name = {n["name"]: n for n in all_data["nodes"]}
    assert by_name["Port of Kaohsiung"]["active_disruptions_count"] == 1
    assert by_name["Port of Kaohsiung"]["linked_companies_count"] == 1
    assert by_name["Port of Yantian"]["active_disruptions_count"] == 1
    assert by_name["Port of Yantian"]["linked_companies_count"] == 1
    assert by_name["Port of Yokohama"]["active_disruptions_count"] == 0
    assert by_name["Port of Yokohama"]["linked_companies_count"] == 2
    assert by_name["Port of Rotterdam"]["active_disruptions_count"] == 0
    assert by_name["Port of Los Angeles"]["active_disruptions_count"] == 0

    # Filters
    port_resp = await api_client.get(
        "/v1/nodes",
        params={"node_type": "PORT"},
        headers=API_HEADERS,
    )
    assert port_resp.status_code == 200
    assert port_resp.json()["count"] == 6
    assert all(n["node_type"] == "port" for n in port_resp.json()["nodes"])

    tw_resp = await api_client.get(
        "/v1/nodes",
        params={"country": "tw"},
        headers=API_HEADERS,
    )
    assert tw_resp.status_code == 200
    assert tw_resp.json()["count"] == 2
    assert {n["name"] for n in tw_resp.json()["nodes"]} == {
        "Port of Kaohsiung",
        "Hsinchu Science Park",
    }

    us_port_resp = await api_client.get(
        "/v1/nodes",
        params={"node_type": "port", "country": "US"},
        headers=API_HEADERS,
    )
    assert us_port_resp.status_code == 200
    assert us_port_resp.json()["count"] == 1
    assert us_port_resp.json()["nodes"][0]["name"] == "Port of Los Angeles"

    # Dynamic active_disruptions_count: add 1 active disruption on Rotterdam & 1 INACTIVE on LA
    webhook_resp = await api_client.post(
        "/v1/ingest/webhook",
        json={
            "source": "port_monitor",
            "external_event_id": "nlrtm-active-check-1",
            "hub_code": "NLRTM",
            "severity": "high",
            "summary": "Terminal crane maintenance slowing discharge.",
        },
        headers=API_HEADERS,
    )
    assert webhook_resp.status_code == 201

    session_factory = get_session_factory()
    async with session_factory() as session:
        la_node = (
            await session.execute(
                select(LogisticsNode).where(LogisticsNode.name == "Port of Los Angeles")
            )
        ).scalar_one()
        session.add(
            DisruptionEvent(
                logistics_node_id=la_node.id,
                affected_company_id=None,
                severity="high",
                event_type="port_congestion",
                summary="Resolved historical berth queue.",
                source="historical_feed",
                external_event_id="uslax-resolved-01",
                is_active=False,
                detected_at=datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc),
            )
        )
        await session.commit()

    updated_resp = await api_client.get("/v1/nodes", headers=API_HEADERS)
    assert updated_resp.status_code == 200
    updated_by_name = {n["name"]: n for n in updated_resp.json()["nodes"]}
    assert updated_by_name["Port of Rotterdam"]["active_disruptions_count"] == 1
    assert updated_by_name["Port of Los Angeles"]["active_disruptions_count"] == 0


async def test_fuzzy_webhook_matching_end_to_end_and_exposure_contract(
    api_client: AsyncClient,
) -> None:
    # 1. Baseline TSLA exposure: 0 active disruptions, 0.0 risk
    baseline_tsla = await api_client.get("/v1/exposure/TSLA", headers=API_HEADERS)
    assert baseline_tsla.status_code == 200
    tsla_before = baseline_tsla.json()
    assert tsla_before["active_disruptions_count"] == 0
    assert tsla_before["overall_chokepoint_risk"] == 0.0

    # 2. Alias node ("Maasvlakte II") + suffix-stripped company ("Atacama Lithium Refining")
    ingest_resp = await api_client.post(
        "/v1/ingest/webhook",
        json={
            "source": "european_port_radar",
            "external_event_id": "rot-alias-norm-01",
            "logistics_node_name": "Maasvlakte II",
            "company_name": "Atacama Lithium Refining",
            "severity": "high",
            "summary": "Deep-sea berth crane failure delaying cathode hydroxide containers.",
        },
        headers=API_HEADERS,
    )
    assert ingest_resp.status_code == 201
    ingest_data = ingest_resp.json()
    assert ingest_data["status"] == "ingested"
    assert ingest_data["matched_node"] == "Port of Rotterdam"
    assert ingest_data["matched_company"] == "Atacama Lithium Refining Corp."
    assert ingest_data["severity"] == "high"

    # 3. Verify persisted DisruptionEvent foreign keys in SQLite
    session_factory = get_session_factory()
    async with session_factory() as session:
        event_row = (
            await session.execute(
                select(DisruptionEvent).where(DisruptionEvent.id == ingest_data["disruption_id"])
            )
        ).scalar_one()
        rotterdam = (
            await session.execute(
                select(LogisticsNode).where(LogisticsNode.name == "Port of Rotterdam")
            )
        ).scalar_one()
        atacama = (
            await session.execute(
                select(Company).where(Company.name == "Atacama Lithium Refining Corp.")
            )
        ).scalar_one()
        assert event_row.logistics_node_id == rotterdam.id
        assert event_row.affected_company_id == atacama.id

    # 4. TSLA exposure updates & exact /v1/exposure/{ticker} JSON contract preserved
    after_tsla = await api_client.get("/v1/exposure/TSLA", headers=API_HEADERS)
    assert after_tsla.status_code == 200
    tsla_after = after_tsla.json()
    assert set(tsla_after.keys()) == {
        "ticker",
        "company_name",
        "overall_chokepoint_risk",
        "active_disruptions_count",
        "dependencies",
    }
    assert tsla_after["active_disruptions_count"] == 1
    assert tsla_after["overall_chokepoint_risk"] > 0.0

    dep_keys = {
        "entity_name",
        "entity_type",
        "tier",
        "dependency_category",
        "estimated_revenue_impact_pct",
        "location",
        "active_alert",
    }
    for dep in tsla_after["dependencies"]:
        assert set(dep.keys()) == dep_keys

    atacama_dep = next(
        d
        for d in tsla_after["dependencies"]
        if d["entity_name"] == "Atacama Lithium Refining Corp."
    )
    assert atacama_dep["tier"] == 2
    assert atacama_dep["location"] == {"country": "NL", "port_or_hub": "Port of Rotterdam"}
    assert atacama_dep["active_alert"]["severity"] == "high"
    assert atacama_dep["active_alert"]["source"] == "european_port_radar"

    # 5. Fuzzy typo webhook end-to-end ("Port of Rotterdan" and NVDA supplier typo)
    typo_rotterdam_resp = await api_client.post(
        "/v1/ingest/webhook",
        json={
            "source": "typos_port_feed",
            "external_event_id": "rot-typo-01",
            "logistics_node_name": "Port of Rotterdan",
            "severity": "medium",
            "summary": "Lock maintenance slowing barge turnarounds.",
        },
        headers=API_HEADERS,
    )
    assert typo_rotterdam_resp.status_code == 201
    assert typo_rotterdam_resp.json()["matched_node"] == "Port of Rotterdam"

    nvda_before = (await api_client.get("/v1/exposure/NVDA", headers=API_HEADERS)).json()
    assert nvda_before["active_disruptions_count"] == 1

    typo_nvda_resp = await api_client.post(
        "/v1/ingest/webhook",
        json={
            "source": "fab_telemetry",
            "external_event_id": "tsmc-typo-01",
            "logistics_node_name": "Hsinchu Science Prk",
            "company_name": "Taiwan Semiconductor Manufacturing Foundry",
            "severity": "critical",
            "summary": "Substation voltage sag paused EUV lithography tools.",
        },
        headers=API_HEADERS,
    )
    assert typo_nvda_resp.status_code == 201
    typo_nvda_data = typo_nvda_resp.json()
    assert typo_nvda_data["matched_node"] == "Hsinchu Science Park"
    assert typo_nvda_data["matched_company"] == "Taiwan Semiconductor Manufacturing Foundry Ops"

    nvda_after = (await api_client.get("/v1/exposure/NVDA", headers=API_HEADERS)).json()
    assert nvda_after["active_disruptions_count"] == 2
    assert nvda_after["overall_chokepoint_risk"] > nvda_before["overall_chokepoint_risk"]


async def test_sec_acceptance_datetime_and_redundant_form_desc_omitted() -> None:
    payload = _build_sec_submissions_payload(
        company_name="NVIDIA Corporation",
        rows=[
            {
                "accessionNumber": "0001045810-26-000099",
                "filingDate": "2026-09-29",
                "form": "8-K",
                "items": ["1.02", "8.01"],
                "primaryDocument": "nvda-20260929.htm",
                "primaryDocDescription": "8-K",
            }
        ],
    )
    payload["filings"]["recent"]["acceptanceDateTime"] = ["2026-09-29T20:38:50.000Z"]

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=payload)

    connector = SECEdgarFilingsConnector(
        ciks={"NVDA": "0001045810"},
        transport=httpx.MockTransport(handler),
        min_request_interval_seconds=0.0,
    )
    events = await connector.fetch_events()
    assert len(events) == 1
    assert events[0].severity == "high"
    assert events[0].detected_at == datetime(2026, 9, 29, 20, 38, 50, tzinfo=timezone.utc)
    assert ": 8-K [" not in events[0].summary
    assert "NVDA SEC Form 8-K (Items: 1.02, 8.01) [" in events[0].summary

