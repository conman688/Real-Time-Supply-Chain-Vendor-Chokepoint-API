"""Zero-key ERCOT live grid conditions connector implementing BaseConnector."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import httpx

from app.config import Settings, get_settings
from app.connectors.base import BaseConnector
from app.schemas import RawDisruptionPayload, SeverityLevel

ERCOT_DAILY_PRC_URL = "https://www.ercot.com/api/1/services/read/dashboards/daily-prc.json"


class _SyncTransportAdapter(httpx.AsyncBaseTransport):
    """Adapts a synchronous httpx.BaseTransport for httpx.AsyncClient."""

    def __init__(self, transport: httpx.BaseTransport) -> None:
        self._transport = transport

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        response = self._transport.handle_request(request)
        if not isinstance(response.stream, httpx.AsyncByteStream):
            try:
                content = response.read()
            finally:
                response.close()
            return httpx.Response(
                status_code=response.status_code,
                headers=response.headers,
                content=content,
                extensions=response.extensions,
            )
        return response

    async def aclose(self) -> None:
        self._transport.close()


def _parse_prc_mw(raw_prc: Any) -> float | None:
    if raw_prc is None:
        return None
    if isinstance(raw_prc, (int, float)):
        return float(raw_prc)
    if isinstance(raw_prc, str):
        cleaned = raw_prc.replace(",", "").strip()
        if not cleaned:
            return None
        try:
            return float(cleaned)
        except ValueError:
            return None
    return None


def _parse_eea_level(raw_eea: Any) -> int:
    try:
        return max(0, int(raw_eea))
    except (TypeError, ValueError):
        return 0


def _parse_detected_at(current: dict[str, Any], payload: dict[str, Any]) -> datetime:
    raw_epoch = current.get("datetime")
    if isinstance(raw_epoch, (int, float)):
        return datetime.fromtimestamp(float(raw_epoch), tz=timezone.utc)

    raw_updated = payload.get("lastUpdated")
    if isinstance(raw_updated, str) and raw_updated.strip():
        text = raw_updated.strip()
        for fmt in ("%Y-%m-%d %H:%M:%S%z", "%Y-%m-%dT%H:%M:%S%z"):
            try:
                return datetime.strptime(text, fmt).astimezone(timezone.utc)
            except ValueError:
                continue
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
            return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)
        except ValueError:
            pass
    return datetime.now(timezone.utc)


def _classify_ercot_severity(
    *,
    eea_level: int,
    state: str,
    prc_mw: float | None,
    settings: Settings,
) -> SeverityLevel | None:
    """Return severity if ERCOT grid reserves are stressed, or None when nominal."""
    if eea_level >= 3 or (prc_mw is not None and prc_mw < settings.ercot_prc_critical_mw):
        return "critical"
    if eea_level == 2 or (prc_mw is not None and prc_mw < settings.ercot_prc_high_mw):
        return "high"
    if (
        eea_level == 1
        or (state and state != "normal")
        or (prc_mw is not None and prc_mw < settings.ercot_prc_warning_mw)
    ):
        return "medium"
    return None


class ERCOTGridStatusConnector(BaseConnector):
    """Fetches live ERCOT Physical Responsive Capability (PRC) and EEA alert status.

    Emits an event for ``ERCOT Central Grid`` (``ERCOT-C``) only when operating
    reserves drop below warning thresholds or an Energy Emergency Alert (EEA)
    / non-normal grid state is active.
    """

    source_name = "ercot_grid_status"
    connector_name = "ERCOTGridStatusConnector"

    def __init__(
        self,
        *,
        settings: Settings | None = None,
        url: str = ERCOT_DAILY_PRC_URL,
        client: httpx.AsyncClient | None = None,
        transport: httpx.AsyncBaseTransport | httpx.BaseTransport | None = None,
    ) -> None:
        self._settings = settings or get_settings()
        self._url = url
        self._client = client
        self._transport = transport

    def _build_client(self) -> tuple[httpx.AsyncClient, bool]:
        if self._client is not None:
            return self._client, False
        async_transport: httpx.AsyncBaseTransport | None = None
        if isinstance(self._transport, httpx.AsyncBaseTransport):
            async_transport = self._transport
        elif isinstance(self._transport, httpx.BaseTransport):
            async_transport = _SyncTransportAdapter(self._transport)
        created = httpx.AsyncClient(
            timeout=self._settings.http_timeout_seconds,
            transport=async_transport,
        )
        return created, True

    async def fetch_events(self) -> list[RawDisruptionPayload]:
        headers = {
            "User-Agent": self._settings.http_user_agent,
            "Accept": "application/json",
        }
        client, should_close = self._build_client()
        try:
            response = await client.get(self._url, headers=headers)
            response.raise_for_status()
            payload = response.json()
        finally:
            if should_close:
                await client.aclose()

        if not isinstance(payload, dict):
            return []
        current = payload.get("current_condition")
        if not isinstance(current, dict):
            return []

        state = str(current.get("state") or "").strip().lower()
        eea_level = _parse_eea_level(current.get("eea_level"))
        prc_mw = _parse_prc_mw(current.get("prc_value"))
        severity = _classify_ercot_severity(
            eea_level=eea_level,
            state=state,
            prc_mw=prc_mw,
            settings=self._settings,
        )
        if severity is None:
            return []

        detected_at = _parse_detected_at(current, payload)
        title = str(current.get("title") or "ERCOT Grid Alert").strip()
        note = str(current.get("condition_note") or "").strip()
        prc_text = f"{prc_mw:,.0f} MW" if prc_mw is not None else "unknown"
        summary_parts = [f"ERCOT {title} (EEA {eea_level}, PRC {prc_text})"]
        if note:
            summary_parts.append(note)
        summary = " — ".join(summary_parts)

        # Daily + state + EEA bucket prevents 5-minute polling from creating duplicate rows
        # while still capturing transitions between alert levels.
        event_id = f"ercot-prc-{detected_at.strftime('%Y%m%d')}-{state or 'alert'}-eea{eea_level}"

        return [
            RawDisruptionPayload(
                source=self.source_name,
                external_event_id=event_id[:160],
                event_type="power_grid_stress",
                summary=summary,
                severity=severity,
                logistics_node_name="ERCOT Central Grid",
                hub_code="ERCOT-C",
                country="US",
                detected_at=detected_at,
                metrics={
                    "eea_level": eea_level,
                    "prc_mw": prc_mw,
                    "state": state,
                },
                raw_payload={
                    "lastUpdated": payload.get("lastUpdated"),
                    "current_condition": current,
                },
            )
        ]
