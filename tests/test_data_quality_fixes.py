"""Regression tests for the 4 live-run data-quality fixes."""

from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest

from app.config import Settings, get_settings
from app.connectors.sec_edgar_filings import SECEdgarFilingsConnector
from app.connectors.us_port_dwell import USPortDwellConnector
from app.database import dispose_engine, get_session_factory, init_db
from app.models import DisruptionEvent, LogisticsNode
from app.services.graph_resolver import resolve_ticker_exposure
from app.services.live_ingestor import classify_anomaly_severity
from app.services.watchlist_catalog import EXTENDED_SEC_CIKS, seed_extended_watchlist
from sqlalchemy import select


def test_sec_extended_watchlist_loads_all_18_ciks() -> None:
    default_conn = SECEdgarFilingsConnector(settings=Settings(sec_use_extended_watchlist=False))
    assert set(default_conn._ciks.keys()) == {"NVDA", "AAPL", "TSLA"}

    extended_conn = SECEdgarFilingsConnector(settings=Settings(sec_use_extended_watchlist=True))
    assert extended_conn._ciks == EXTENDED_SEC_CIKS


async def test_sec_filters_low_severity_and_old_filings() -> None:
    now = datetime.now(timezone.utc)
    recent_date = (now - timedelta(days=5)).strftime("%Y-%m-%d")
    old_date = (now - timedelta(days=120)).strftime("%Y-%m-%d")

    payload = {
        "name": "NVIDIA Corporation",
        "filings": {
            "recent": {
                "accessionNumber": [
                    "0001045810-26-000001",
                    "0001045810-26-000002",
                    "0001045810-26-000003",
                ],
                "filingDate": [recent_date, recent_date, old_date],
                "form": ["8-K", "10-Q", "8-K"],
                "items": [["1.02"], [], ["1.02"]],
                "primaryDocument": ["a.htm", "b.htm", "c.htm"],
                "primaryDocDescription": ["8-K", "Quarterly Report", "8-K"],
            }
        },
    }

    settings = Settings(
        sec_include_low_severity=False,
        sec_max_filing_age_days=30,
    )
    conn = SECEdgarFilingsConnector(
        ciks={"NVDA": "0001045810"},
        settings=settings,
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json=payload)),
        min_request_interval_seconds=0.0,
    )
    events = await conn.fetch_events()
    assert [e.external_event_id for e in events] == ["0001045810-26-000001"]
    assert events[0].severity == "high"


async def test_us_port_dwell_surfaces_elevated_rail_and_caps_stale_severity() -> None:
    fresh_month = datetime.now(timezone.utc).strftime("%Y-%m")
    stale_month = (datetime.now(timezone.utc) - timedelta(days=90)).strftime("%Y-%m")

    fresh_payload = {
        "data": [
            {
                "id": "boxdwell/la-long-beach-average-dwell",
                "data_through": fresh_month,
                "page_url": "https://the-dwell.com/boxdwell/la-long-beach-average-dwell",
                "values": [
                    {"series": "Leaving by truck", "date": fresh_month, "value": 3.1},
                    {"series": "Leaving by rail", "date": fresh_month, "value": 8.16},
                ],
            }
        ]
    }
    fresh_events = await USPortDwellConnector(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json=fresh_payload))
    ).fetch_events()
    assert len(fresh_events) == 1
    assert fresh_events[0].metrics["rail_elevated"] is True
    assert fresh_events[0].metrics["is_stale"] is False
    assert "ELEVATED" in fresh_events[0].summary
    # Elevated fresh rail dwell (8.16 >= 6.0) escalates severity to critical via classify_anomaly_severity.
    assert classify_anomaly_severity(fresh_events[0]) == "critical"

    stale_payload = {
        "data": [
            {
                "id": "boxdwell/la-long-beach-average-dwell",
                "data_through": stale_month,
                "page_url": "https://the-dwell.com/boxdwell/la-long-beach-average-dwell",
                "values": [
                    {"series": "Leaving by truck", "date": stale_month, "value": 3.6},
                    {"series": "Leaving by rail", "date": stale_month, "value": 8.16},
                ],
            }
        ]
    }
    stale_events = await USPortDwellConnector(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json=stale_payload))
    ).fetch_events()
    assert stale_events[0].metrics["is_stale"] is True
    assert "stale:" in stale_events[0].summary
    # Stale monthly reading is capped at "medium" so it doesn't trigger a false panic alert.
    assert classify_anomaly_severity(stale_events[0]) == "medium"


async def test_exposure_counts_all_stacked_active_alerts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_file = tmp_path / "stacked_alerts.db"
    monkeypatch.setenv("DATABASE_URL", f"sqlite+aiosqlite:///{db_file}")
    get_settings.cache_clear()
    await dispose_engine()
    await init_db()

    session_factory = get_session_factory()
    async with session_factory() as session:
        await seed_extended_watchlist(session)
        la_node = (
            await session.execute(
                select(LogisticsNode).where(LogisticsNode.name == "Port of Los Angeles")
            )
        ).scalar_one()
        for idx, sev in enumerate(("high", "medium", "low"), start=1):
            session.add(
                DisruptionEvent(
                    logistics_node_id=la_node.id,
                    severity=sev,
                    event_type="port_congestion",
                    summary=f"Stacked alert {idx}",
                    source="stack_test",
                    external_event_id=f"stack-{idx}",
                    is_active=True,
                    detected_at=datetime.now(timezone.utc),
                )
            )
        await session.commit()

        tsla = await resolve_ticker_exposure(session, "TSLA")
        assert tsla is not None
        assert tsla.active_disruptions_count == 3
        la_dep = next(d for d in tsla.dependencies if d.location.port_or_hub == "Port of Los Angeles")
        assert la_dep.active_alert is not None
        assert la_dep.active_alert.severity == "high"

    await dispose_engine()
    get_settings.cache_clear()
