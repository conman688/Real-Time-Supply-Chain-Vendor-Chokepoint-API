"""Offline tests for outbound alert notifier and USPortDwellConnector."""

from datetime import datetime, timezone
from pathlib import Path
import json

import httpx
import pytest

from app.config import Settings, get_settings
from app.connectors.us_port_dwell import USPortDwellConnector
from app.database import dispose_engine, get_session_factory, init_db
from app.models import DisruptionEvent
from app.services.alert_notifier import (
    detect_webhook_format,
    format_notification_payload,
    send_alert_notification,
)
from app.services.live_ingestor import run_ingestion
from app.services.watchlist_catalog import seed_extended_watchlist


def _sample_event(severity: str = "high") -> DisruptionEvent:
    return DisruptionEvent(
        id=42,
        severity=severity,
        event_type="port_congestion",
        summary="Container dwell reached 4.2 days at Port of Los Angeles.",
        source="us_port_dwell",
        external_event_id="dwell-uslax-2026-10",
        is_active=True,
        detected_at=datetime(2026, 12, 29, 12, 0, 0, tzinfo=timezone.utc),
    )


def test_webhook_format_detection_and_payload_shapes() -> None:
    ev = _sample_event("critical")
    assert detect_webhook_format("https://discord.com/api/webhooks/123/abc") == "discord"
    assert detect_webhook_format("https://hooks.slack.com/services/T/B/X") == "slack"
    assert detect_webhook_format("https://example.com/hook") == "generic"
    assert detect_webhook_format("https://example.com/hook", "discord") == "discord"

    discord = format_notification_payload(
        webhook_format="discord",
        event=ev,
        node_name="Port of Los Angeles",
        affected_tickers=["TSLA", "NVDA"],
    )
    assert discord["embeds"][0]["title"].startswith("[CRITICAL]")

    slack = format_notification_payload(
        webhook_format="slack",
        event=ev,
        node_name="Port of Los Angeles",
        affected_tickers=["TSLA"],
    )
    assert "*[CRITICAL]" in slack["text"]
    assert "TSLA" in slack["text"]

    generic = format_notification_payload(
        webhook_format="generic",
        event=ev,
        node_name="Port of Los Angeles",
        affected_tickers=["TSLA"],
    )
    assert generic["event_id"] == 42
    assert generic["severity"] == "critical"


async def test_send_alert_notification_thresholds_and_resilience() -> None:
    captured: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(204)

    settings = Settings(
        alert_webhook_url="https://discord.com/api/webhooks/1/tok",
        alert_min_severity="high",
    )

    # Below threshold -> skipped
    assert not await send_alert_notification(
        _sample_event("medium"),
        settings=settings,
        transport=httpx.MockTransport(handler),
    )
    assert captured == []

    # Meets threshold -> delivered
    assert await send_alert_notification(
        _sample_event("high"),
        settings=settings,
        node_name="Port of Los Angeles",
        affected_tickers=["TSLA"],
        transport=httpx.MockTransport(handler),
    )
    assert len(captured) == 1
    assert captured[0]["username"] == "Chokepoint Radar"

    # Webhook 500 error -> returns False without raising
    failing = httpx.MockTransport(lambda _r: httpx.Response(500, text="error"))
    assert not await send_alert_notification(
        _sample_event("critical"),
        settings=settings,
        transport=failing,
    )


async def test_us_port_dwell_connector_parses_latest_json_and_attribution() -> None:
    latest_payload = {
        "data": [
            {
                "id": "boxdwell/la-long-beach-average-dwell",
                "data_through": "2026-10",
                "page_url": "https://the-dwell.com/boxdwell/la-long-beach-average-dwell",
                "values": [
                    {"series": "Leaving by truck", "date": "2026-10", "value": 3.6},
                    {"series": "Leaving by rail", "date": "2026-10", "value": 8.16},
                ],
            },
            {
                "id": "port/la-long-beach",
                "data_through": "2026-12-15",
                "page_url": "https://the-dwell.com/port/la-long-beach",
                "values": [{"series": "Vessels awaiting berth", "date": "2026-12-15", "value": 3}],
            },
            {
                "id": "port/savannah",
                "data_through": "2026-12-15",
                "page_url": "https://the-dwell.com/port/savannah",
                "values": [{"series": "Vessels awaiting berth", "date": "2026-12-15", "value": 10}],
            },
        ]
    }

    connector = USPortDwellConnector(
        settings=Settings(port_queue_warning_vessels=5),
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json=latest_payload)),
    )
    events = await connector.fetch_events()
    # LA queue (3 < 5) is skipped; LA dwell (3.6 truck) + Savannah queue (10 >= 10 -> high) are emitted.
    assert len(events) == 2
    by_id = {e.external_event_id: e for e in events}
    la_dwell = by_id["dwell-uslax-2026-10"]
    assert la_dwell.metrics["dwell_days"] == 3.6
    assert la_dwell.metrics["rail_dwell_days"] == 8.16
    assert "the-dwell.com" in la_dwell.summary

    sav_queue = by_id["queue-ussav-2026-12-15"]
    assert sav_queue.severity == "high"
    assert sav_queue.hub_code == "USSAV"
    assert "the-dwell.com" in sav_queue.summary


async def test_ingestion_triggers_notifier_only_for_new_high_events(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_file = tmp_path / "notify_test.db"
    monkeypatch.setenv("DATABASE_URL", f"sqlite+aiosqlite:///{db_file}")
    monkeypatch.setenv("API_KEY", "test-secret-key")
    get_settings.cache_clear()
    await dispose_engine()
    await init_db()

    session_factory = get_session_factory()
    async with session_factory() as session:
        await seed_extended_watchlist(session)

    sent_payloads: list[dict] = []

    async def fake_notify(event, *, settings=None, node_name=None, company_name=None, **_kw):
        sent_payloads.append(
            {
                "event_id": event.id,
                "severity": event.severity,
                "logistics_node": node_name,
                "affected_company": company_name,
            }
        )
        return True

    monkeypatch.setattr("app.services.live_ingestor.send_alert_notification", fake_notify)

    latest_payload = {
        "data": [
            {
                "id": "port/savannah",
                "data_through": "2026-12-15",
                "page_url": "https://the-dwell.com/port/savannah",
                "values": [{"series": "Vessels awaiting berth", "date": "2026-12-15", "value": 11}],
            }
        ]
    }
    connector = USPortDwellConnector(
        settings=Settings(port_queue_warning_vessels=5),
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json=latest_payload)),
    )
    cfg = Settings(
        alert_webhook_url="https://example.com/alerts",
        alert_min_severity="high",
    )

    async with session_factory() as session:
        await run_ingestion(session, connectors=[connector], settings=cfg)
        assert len(sent_payloads) == 1
        assert sent_payloads[0]["logistics_node"] == "Port of Savannah"

        # Second identical run deduplicates -> NO duplicate outbound notification.
        await run_ingestion(session, connectors=[connector], settings=cfg)
        assert len(sent_payloads) == 1

    await dispose_engine()
    get_settings.cache_clear()
