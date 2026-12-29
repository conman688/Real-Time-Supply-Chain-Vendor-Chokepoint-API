"""Tests for /health readiness probe, IngestionScheduler lifecycle, and Alembic migrations."""

import asyncio
from datetime import datetime, timezone
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from httpx import ASGITransport, AsyncClient
from sqlalchemy import inspect

from app.config import Settings, get_settings
from app.connectors.base import BaseConnector
from app.database import dispose_engine, get_engine, get_session_factory, init_db
from app.main import create_app
from app.schemas import RawDisruptionPayload
from app.services.ingestion_mock import seed_mock_data
from app.services.scheduler import IngestionScheduler


class _StaticTestConnector(BaseConnector):
    source_name = "scheduler_test_feed"
    connector_name = "StaticTestConnector"

    def __init__(self, *, fail: bool = False, delay_seconds: float = 0.0) -> None:
        self._fail = fail
        self._delay_seconds = delay_seconds
        self.calls = 0

    async def fetch_events(self) -> list[RawDisruptionPayload]:
        self.calls += 1
        if self._delay_seconds:
            await asyncio.sleep(self._delay_seconds)
        if self._fail:
            raise RuntimeError("Upstream feed timeout")
        return [
            RawDisruptionPayload(
                source=self.source_name,
                external_event_id=f"sched-event-{self.calls}",
                event_type="port_congestion",
                summary="Scheduled congestion check exceeded threshold at Port of Rotterdam.",
                logistics_node_name="Port of Rotterdam",
                hub_code="NLRTM",
                country="NL",
                severity="high",
                detected_at=datetime(2026, 12, 29, 12, 0, 0, tzinfo=timezone.utc),
                metrics={"dwell_days": 4.4},
            )
        ]


@pytest.fixture()
async def isolated_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = tmp_path / "phase3_test.db"
    db_url = f"sqlite+aiosqlite:///{db_file}"
    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("API_KEY", "test-secret-key")
    monkeypatch.setenv("LIVE_INGESTION_ENABLED", "false")
    monkeypatch.setenv("AUTO_SEED_MOCK_DATA", "true")
    get_settings.cache_clear()
    await dispose_engine()
    yield db_file, db_url
    await dispose_engine()
    get_settings.cache_clear()


async def test_health_endpoint_unauthenticated_and_secret_free(isolated_db) -> None:
    await init_db()
    app = create_app()
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["database"] == "ok"
    assert body["live_ingestion_enabled"] is False
    assert body["scheduler"]["enabled"] is False
    assert body["scheduler"]["running"] is False
    assert "api_key" not in resp.text.lower()
    assert "test-secret-key" not in resp.text


async def test_scheduler_disabled_by_default_and_runs_periodically(isolated_db) -> None:
    await init_db()
    session_factory = get_session_factory()
    async with session_factory() as session:
        await seed_mock_data(session, only_if_empty=True)

    connector = _StaticTestConnector()
    disabled_sched = IngestionScheduler(
        settings=Settings(live_ingestion_enabled=False),
        connectors=[connector],
        interval_seconds=0.05,
    )
    disabled_sched.start()
    assert disabled_sched.is_running is False
    await disabled_sched.stop()

    active_sched = IngestionScheduler(
        settings=Settings(live_ingestion_enabled=True),
        connectors=[connector],
        interval_seconds=0.05,
        run_on_startup=True,
    )
    active_sched.start()
    try:
        for _ in range(30):
            if active_sched.status().cycles_completed >= 2:
                break
            await asyncio.sleep(0.02)
    finally:
        await active_sched.stop()

    status = active_sched.status()
    assert status.running is False
    assert status.cycles_completed >= 2
    assert status.last_error is None
    assert status.last_run_at is not None
    assert connector.calls >= 2


async def test_scheduler_single_flight_and_error_resilience(isolated_db) -> None:
    await init_db()
    slow_connector = _StaticTestConnector(delay_seconds=0.15)
    sched = IngestionScheduler(
        settings=Settings(live_ingestion_enabled=True),
        connectors=[slow_connector],
        interval_seconds=60.0,
    )

    first, second = await asyncio.gather(sched.run_once(), sched.run_once())
    assert len(first) == 1 or len(second) == 1
    assert first == [] or second == []
    assert slow_connector.calls == 1

    failing = _StaticTestConnector(fail=True)
    failing_sched = IngestionScheduler(
        settings=Settings(live_ingestion_enabled=True),
        connectors=[failing],
        interval_seconds=60.0,
    )
    runs = await failing_sched.run_once()
    assert len(runs) == 1
    assert runs[0].status == "failed"
    assert "timeout" in (failing_sched.status().last_error or "").lower()


async def test_alembic_upgrade_downgrade_and_api_round_trip(
    isolated_db,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _db_file, db_url = isolated_db
    repo_root = Path(__file__).resolve().parent.parent
    alembic_cfg = Config(str(repo_root / "alembic.ini"))
    alembic_cfg.set_main_option("sqlalchemy.url", db_url)

    # Upgrade fresh SQLite DB to head.
    command.upgrade(alembic_cfg, "head")

    engine = get_engine(db_url)
    async with engine.connect() as conn:
        tables = await conn.run_sync(lambda sync_conn: set(inspect(sync_conn).get_table_names()))
    assert {
        "companies",
        "logistics_nodes",
        "supplier_relationships",
        "disruption_events",
        "ingestion_runs",
        "alembic_version",
    }.issubset(tables)

    # Verify seeding and API endpoints work directly on Alembic-created tables.
    session_factory = get_session_factory(db_url)
    async with session_factory() as session:
        await seed_mock_data(session, only_if_empty=True)

    app = create_app()
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        exp = await client.get("/v1/exposure/NVDA", headers={"X-API-Key": "test-secret-key"})
        assert exp.status_code == 200
        assert exp.json()["ticker"] == "NVDA"
        assert exp.json()["active_disruptions_count"] == 1

    await dispose_engine()

    # Verify downgrade to base removes application tables cleanly.
    command.downgrade(alembic_cfg, "base")
    engine = get_engine(db_url)
    async with engine.connect() as conn:
        remaining = await conn.run_sync(lambda sync_conn: set(inspect(sync_conn).get_table_names()))
    assert "companies" not in remaining
    assert "disruption_events" not in remaining
    assert "ingestion_runs" not in remaining

    # Re-apply upgrade head to confirm repeatability.
    command.upgrade(alembic_cfg, "head")
