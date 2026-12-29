"""Offline unit and ingestion tests for ERCOTGridStatusConnector and USGSEarthquakesConnector."""

from datetime import datetime, timezone
from pathlib import Path

import httpx
import pytest

from app.config import Settings, get_settings
from app.connectors.ercot_grid_status import ERCOTGridStatusConnector
from app.connectors.usgs_earthquakes import USGSEarthquakesConnector, haversine_km
from app.database import dispose_engine, get_session_factory, init_db
from app.services.graph_resolver import resolve_ticker_exposure
from app.services.ingestion_mock import seed_mock_data
from app.services.live_ingestor import run_ingestion


@pytest.fixture()
async def seeded_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = tmp_path / "phase4_test.db"
    monkeypatch.setenv("DATABASE_URL", f"sqlite+aiosqlite:///{db_file}")
    monkeypatch.setenv("API_KEY", "test-secret-key")
    monkeypatch.setenv("LIVE_INGESTION_ENABLED", "false")
    get_settings.cache_clear()
    await dispose_engine()
    await init_db()
    session_factory = get_session_factory()
    async with session_factory() as session:
        await seed_mock_data(session, only_if_empty=True)
    yield session_factory
    await dispose_engine()
    get_settings.cache_clear()


async def test_ercot_normal_conditions_returns_empty() -> None:
    payload = {
        "lastUpdated": "2026-12-29 17:11:44-0600",
        "current_condition": {
            "condition_note": "There is enough power for current demand.",
            "eea_level": 0,
            "state": "normal",
            "title": "Normal Conditions",
            "prc_value": "15,231",
            "datetime": 1798585904,
        },
    }

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=payload)

    connector = ERCOTGridStatusConnector(
        settings=Settings(),
        transport=httpx.MockTransport(handler),
    )
    assert await connector.fetch_events() == []


@pytest.mark.parametrize(
    ("eea_level", "state", "prc_value", "expected_severity"),
    [
        (1, "watch", "2,850", "medium"),
        (2, "emergency", "2,100", "high"),
        (3, "emergency", "1,100", "critical"),
        (0, "normal", "2,600", "medium"),
        (0, "conservation", "4,500", "medium"),
    ],
)
async def test_ercot_stress_severity_mapping_and_dedup_id(
    eea_level: int,
    state: str,
    prc_value: str,
    expected_severity: str,
) -> None:
    payload = {
        "lastUpdated": "2026-12-29 17:11:44-0600",
        "current_condition": {
            "condition_note": "Operating reserves are tight.",
            "eea_level": eea_level,
            "state": state,
            "title": "Reserve Alert",
            "prc_value": prc_value,
            "datetime": 1798585904,
        },
    }

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["user-agent"] == "TestAgent/1.0 (ops@example.com)"
        return httpx.Response(200, json=payload)

    connector = ERCOTGridStatusConnector(
        settings=Settings(http_user_agent="TestAgent/1.0 (ops@example.com)"),
        transport=httpx.MockTransport(handler),
    )
    events = await connector.fetch_events()
    assert len(events) == 1
    ev = events[0]
    assert ev.source == "ercot_grid_status"
    assert ev.severity == expected_severity
    assert ev.logistics_node_name == "ERCOT Central Grid"
    assert ev.hub_code == "ERCOT-C"
    assert ev.detected_at == datetime.fromtimestamp(1798585904, tz=timezone.utc)
    assert ev.external_event_id == f"ercot-prc-20261229-{state}-eea{eea_level}"


async def test_usgs_earthquakes_proximity_mapping_and_ocean_filter() -> None:
    geojson = {
        "type": "FeatureCollection",
        "features": [
            # Near Hsinchu Science Park (Taiwan) — high severity via magnitude >= 6.0
            {
                "type": "Feature",
                "id": "us_tw_hsinchu_01",
                "properties": {
                    "mag": 6.2,
                    "place": "15 km E of Hsinchu, Taiwan",
                    "time": 1798563713000,
                    "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us_tw_hsinchu_01",
                    "alert": "orange",
                    "tsunami": 0,
                    "title": "M 6.2 - 15 km E of Hsinchu, Taiwan",
                },
                "geometry": {"type": "Point", "coordinates": [121.15, 24.78, 12.0]},
            },
            # Near Port of Yokohama with tsunami flag — critical (mag 6.6 + tsunami=1)
            {
                "type": "Feature",
                "id": "us_jp_yokohama_02",
                "properties": {
                    "mag": 6.6,
                    "place": "Near Tokyo Bay, Japan",
                    "time": 1798564000000,
                    "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us_jp_yokohama_02",
                    "alert": "yellow",
                    "tsunami": 1,
                    "title": "M 6.6 - Near Tokyo Bay, Japan",
                },
                "geometry": {"type": "Point", "coordinates": [139.85, 35.30, 20.0]},
            },
            # Remote South Pacific earthquake — must be filtered out
            {
                "type": "Feature",
                "id": "us_ocean_skip_03",
                "properties": {
                    "mag": 5.5,
                    "place": "103 km W of Lata, Solomon Islands",
                    "time": 1798563713000,
                    "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us_ocean_skip_03",
                    "alert": None,
                    "tsunami": 0,
                    "title": "M 5.5 - Solomon Islands",
                },
                "geometry": {"type": "Point", "coordinates": [164.85, -10.65, 77.2]},
            },
        ],
    }

    def handler(request: httpx.Request) -> httpx.Response:
        assert "usgs.gov" in str(request.url)
        return httpx.Response(200, json=geojson)

    connector = USGSEarthquakesConnector(transport=httpx.MockTransport(handler))
    events = await connector.fetch_events()
    assert len(events) == 2

    by_id = {e.external_event_id: e for e in events}
    tw = by_id["us_tw_hsinchu_01"]
    assert tw.logistics_node_name == "Hsinchu Science Park"
    assert tw.hub_code == "TWHSP"
    assert tw.severity == "high"

    jp = by_id["us_jp_yokohama_02"]
    assert jp.logistics_node_name == "Port of Yokohama"
    assert jp.severity == "critical"
    assert "tsunami flag active" in jp.summary
    assert haversine_km(24.7824, 121.0063, 24.78, 121.15) < 20.0


async def test_ercot_and_usgs_end_to_end_ingestion_and_dedup(seeded_db) -> None:
    session_factory = seeded_db
    ercot_payload = {
        "lastUpdated": "2026-12-29 17:11:44-0600",
        "current_condition": {
            "condition_note": "Emergency conservation requested.",
            "eea_level": 2,
            "state": "emergency",
            "title": "EEA Level 2",
            "prc_value": "2,050",
            "datetime": 1798585904,
        },
    }
    usgs_payload = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "id": "us_tw_hsinchu_e2e",
                "properties": {
                    "mag": 5.8,
                    "place": "Hsinchu, Taiwan",
                    "time": 1798563713000,
                    "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us_tw_hsinchu_e2e",
                    "alert": "yellow",
                    "tsunami": 0,
                    "title": "M 5.8 - Hsinchu, Taiwan",
                },
                "geometry": {"type": "Point", "coordinates": [121.10, 24.75, 10.0]},
            }
        ],
    }

    ercot = ERCOTGridStatusConnector(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json=ercot_payload))
    )
    usgs = USGSEarthquakesConnector(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json=usgs_payload))
    )

    async with session_factory() as session:
        first_runs = await run_ingestion(session, connectors=[ercot, usgs])
        assert [r.status for r in first_runs] == ["success", "success"]
        assert [r.disruptions_ingested for r in first_runs] == [1, 1]

        second_runs = await run_ingestion(session, connectors=[ercot, usgs])
        assert [r.disruptions_ingested for r in second_runs] == [0, 0]

        nvda = await resolve_ticker_exposure(session, "NVDA")
        assert nvda is not None
        assert nvda.active_disruptions_count == 2  # existing Kaohsiung + new Hsinchu quake

        aapl = await resolve_ticker_exposure(session, "AAPL")
        assert aapl is not None
        assert aapl.active_disruptions_count == 2  # existing Yantian + new ERCOT alert
