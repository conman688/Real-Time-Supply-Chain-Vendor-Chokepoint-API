"""Offline unit tests for TWPortKaohsiungConnector and EliaGridCongestionConnector."""

from datetime import datetime, timezone

import httpx

from app.config import Settings
from app.connectors.elia_grid_congestion import EliaGridCongestionConnector
from app.connectors.twport_kaohsiung import TWPortKaohsiungConnector


def _make_big5_xml(
    count: int,
    ship_type_name: str = "貨櫃船",
    ship_type_code: str = "C1",
) -> bytes:
    ships = "".join(
        f"<SHIP><PORT>KHH</PORT><SHIP_TYPE>{ship_type_code}</SHIP_TYPE>"
        f"<SHIP_TYPE_NAME>{ship_type_name}</SHIP_TYPE_NAME></SHIP>"
        for _ in range(count)
    )
    xml = f'<?xml version="1.0" encoding="BIG5"?><OPEN_DATA><SHIPS>{ships}</SHIPS></OPEN_DATA>'
    return xml.encode("big5")


async def test_twport_kaohsiung_quiet_when_below_thresholds() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("type") == "04":
            return httpx.Response(200, content=_make_big5_xml(20))
        return httpx.Response(200, content=_make_big5_xml(50))

    connector = TWPortKaohsiungConnector(
        settings=Settings(
            kaohsiung_anchorage_warning_vessels=35,
            kaohsiung_arrival_warning_vessels=80,
        ),
        transport=httpx.MockTransport(handler),
    )
    assert await connector.fetch_events() == []


async def test_twport_kaohsiung_detects_surge_and_counts_containers() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("type") == "04":
            return httpx.Response(200, content=_make_big5_xml(50, "貨櫃船", "C1"))
        return httpx.Response(200, content=_make_big5_xml(85, "工作平台船", "C2M"))

    connector = TWPortKaohsiungConnector(
        settings=Settings(
            kaohsiung_anchorage_warning_vessels=35,
            kaohsiung_arrival_warning_vessels=80,
        ),
        transport=httpx.MockTransport(handler),
    )
    events = await connector.fetch_events()
    assert len(events) == 1
    ev = events[0]
    assert ev.source == "twport_kaohsiung"
    assert ev.logistics_node_name == "Port of Kaohsiung"
    assert ev.hub_code == "TWKHH"
    assert ev.severity == "high"  # 50 >= int(35 * 1.4) == 49
    assert ev.metrics["anchored_vessels"] == 50
    assert ev.metrics["anchored_container_vessels"] == 50
    assert ev.metrics["arrival_forecast_vessels"] == 85
    assert ev.metrics["arrival_container_vessels"] == 0


async def test_elia_grid_quiet_on_low_and_alerts_on_high_with_dedup() -> None:
    low_payload = {
        "results": [
            {
                "datetime": "2026-12-30T22:00:00+00:00",
                "zonename": "Merksem",
                "cri_level_up": "Low",
                "cri_level_down": "Low",
                "cap_up": None,
                "cap_down": None,
            }
        ]
    }
    quiet = EliaGridCongestionConnector(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json=low_payload))
    )
    assert await quiet.fetch_events() == []

    stress_payload = {
        "results": [
            {
                "datetime": "2026-12-30T22:00:00+00:00",
                "zonename": "Merksem",
                "cri_level_up": "High",
                "cri_level_down": "Low",
                "cap_up": 120,
                "cap_down": None,
            },
            # Same day + zone + severity -> deduplicated in-batch
            {
                "datetime": "2026-12-30T21:00:00+00:00",
                "zonename": "Merksem",
                "cri_level_up": "High",
                "cri_level_down": "Medium",
                "cap_up": 115,
                "cap_down": None,
            },
            {
                "datetime": "2026-12-30T22:00:00+00:00",
                "zonename": "380kV",
                "cri_level_up": "Low",
                "cri_level_down": "Medium",
                "cap_up": None,
                "cap_down": 80,
            },
        ]
    }
    stressed = EliaGridCongestionConnector(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json=stress_payload))
    )
    events = await stressed.fetch_events()
    assert len(events) == 2
    by_zone = {e.metrics["zone"]: e for e in events}
    merksem = by_zone["Merksem"]
    assert merksem.severity == "high"
    assert merksem.logistics_node_name == "Port of Antwerp"
    assert merksem.hub_code == "BEANR"
    assert merksem.detected_at == datetime(2026, 12, 30, 22, 0, 0, tzinfo=timezone.utc)
    assert by_zone["380kV"].severity == "medium"
