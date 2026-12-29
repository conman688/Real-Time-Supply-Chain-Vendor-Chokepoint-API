"""Lightweight, opt-in asyncio scheduler for periodic connector ingestion."""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone

from app.config import Settings, get_settings
from app.connectors.base import BaseConnector
from app.database import get_session_factory
from app.models import IngestionRun
from app.schemas import SchedulerStatus
from app.services.live_ingestor import run_ingestion

logger = logging.getLogger(__name__)


class IngestionScheduler:
    """Single-flight background polling loop for registered ingestion connectors.

    Activated only when ``LIVE_INGESTION_ENABLED=true`` (or explicitly started in tests).
    Uses an ``asyncio.Lock`` so overlapping cycles never collide and an ``asyncio.Event``
    so shutdown cancels immediately without waiting for the poll interval.
    """

    def __init__(
        self,
        *,
        settings: Settings | None = None,
        connectors: list[BaseConnector] | None = None,
        interval_seconds: float | None = None,
        run_on_startup: bool | None = None,
    ) -> None:
        cfg = settings or get_settings()
        self._settings = cfg
        self._connectors = connectors
        self._interval_seconds = float(
            interval_seconds
            if interval_seconds is not None
            else cfg.ingestion_poll_interval_seconds
        )
        if self._interval_seconds <= 0:
            raise ValueError("interval_seconds must be greater than 0.")
        self._run_on_startup = (
            bool(run_on_startup)
            if run_on_startup is not None
            else cfg.scheduler_run_on_startup
        )
        self._enabled = cfg.live_ingestion_enabled
        self._lock = asyncio.Lock()
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._cycles_completed = 0
        self._last_run_at: datetime | None = None
        self._last_error: str | None = None

    @property
    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    def status(self) -> SchedulerStatus:
        """Return a safe, secret-free snapshot of scheduler state."""
        return SchedulerStatus(
            enabled=self._enabled,
            running=self.is_running,
            interval_seconds=self._interval_seconds,
            cycles_completed=self._cycles_completed,
            last_error=self._last_error,
            last_run_at=self._last_run_at,
        )

    async def run_once(self) -> list[IngestionRun]:
        """Execute one single-flight ingestion cycle across configured connectors."""
        if self._lock.locked():
            logger.debug("Skipping scheduled ingestion cycle because a prior cycle is still running.")
            return []

        async with self._lock:
            session_factory = get_session_factory()
            try:
                async with session_factory() as session:
                    runs = await run_ingestion(
                        session,
                        connectors=self._connectors,
                        settings=self._settings,
                    )
                self._cycles_completed += 1
                self._last_run_at = datetime.now(timezone.utc)
                failed = [r for r in runs if r.status == "failed"]
                self._last_error = (
                    "; ".join(f"{r.source_name}: {r.error_message}" for r in failed)
                    if failed
                    else None
                )
                return runs
            except Exception as exc:
                self._last_error = str(exc)
                self._last_run_at = datetime.now(timezone.utc)
                logger.exception("Scheduled ingestion cycle failed: %s", exc)
                return []

    async def _loop(self) -> None:
        if self._run_on_startup and not self._stop_event.is_set():
            await self.run_once()

        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=self._interval_seconds,
                )
                break
            except TimeoutError:
                await self.run_once()

    def start(self, *, force: bool = False) -> None:
        """Start the background loop when enabled (or when force=True in tests)."""
        if self.is_running:
            return
        if not self._enabled and not force:
            return
        self._stop_event.clear()
        self._task = asyncio.create_task(self._loop(), name="ingestion-scheduler")

    async def stop(self) -> None:
        """Signal shutdown and await clean task termination."""
        self._stop_event.set()
        if self._task is None:
            return
        task = self._task
        self._task = None
        if not task.done():
            try:
                await asyncio.wait_for(task, timeout=5.0)
            except (TimeoutError, asyncio.CancelledError):
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
