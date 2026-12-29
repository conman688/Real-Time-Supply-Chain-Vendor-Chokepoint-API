"""Zero-key Belgian/Antwerp power grid congestion connector via Elia Open Data.

Source: https://opendata.elia.be/api/explore/v2.1/catalog/datasets/ods183/records
Monitors the Congestion Risk Indicator (CRI) for electrical zones serving the
Port of Antwerp industrial corridor (``Merksem``) and the national ``380kV`` backbone.
Quiet when all monitored zones report ``Low`` congestion risk.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import httpx

from app.config import Settings, get_settings
from app.connectors.base import BaseConnector
from app.schemas import RawDisruptionPayload, SeverityLevel

ELIA_CRI_URL = "https://opendata.elia.be/api/explore/v2.1/catalog/datasets/ods183/records"
DEFAULT_ELIA_ZONES: tuple[str, ...] = ("Merksem", "380kV")

_CRI_SEVERITY: dict[str, SeverityLevel] = {
    "medium": "medium",
    "moderate": "medium",
    "high": "high",
    "very high": "critical",
    "critical": "critical",
}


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


def _parse_iso_utc(raw_dt: Any) -> datetime:
    if isinstance(raw_dt, str) and raw_dt.strip():
        try:
            parsed = datetime.fromisoformat(raw_dt.strip().replace("Z", "+00:00"))
            return (
                parsed.replace(tzinfo=timezone.utc)
                if parsed.tzinfo is None
                else parsed.astimezone(timezone.utc)
            )
        except ValueError:
            pass
    return datetime.now(timezone.utc)


def _worst_cri_severity(up: str, down: str) -> SeverityLevel | None:
    rank = {"medium": 1, "high": 2, "critical": 3}
    best: SeverityLevel | None = None
    for level in (up, down):
        mapped = _CRI_SEVERITY.get(level.strip().lower())
        if mapped is not None and (best is None or rank[mapped] > rank[best]):
            best = mapped
    return best


class EliaGridCongestionConnector(BaseConnector):
    """Monitors Elia grid congestion risk near Port of Antwerp (BEANR)."""

    source_name = "elia_grid_congestion"
    connector_name = "EliaGridCongestionConnector"

    def __init__(
        self,
        *,
        settings: Settings | None = None,
        url: str = ELIA_CRI_URL,
        zones: tuple[str, ...] = DEFAULT_ELIA_ZONES,
        limit: int = 24,
        client: httpx.AsyncClient | None = None,
        transport: httpx.AsyncBaseTransport | httpx.BaseTransport | None = None,
    ) -> None:
        self._settings = settings or get_settings()
        self._url = url
        self._zones = zones
        self._limit = max(1, limit)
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
        zone_clause = " OR ".join(f'zonename="{z}"' for z in self._zones)
        params = {
            "where": zone_clause,
            "order_by": "datetime desc",
            "limit": str(self._limit),
        }

        client, should_close = self._build_client()
        try:
            response = await client.get(self._url, params=params, headers=headers)
            response.raise_for_status()
            payload = response.json()
        finally:
            if should_close:
                await client.aclose()

        if not isinstance(payload, dict):
            return []
        results = payload.get("results")
        if not isinstance(results, list):
            return []

        events: list[RawDisruptionPayload] = []
        seen_ids: set[str] = set()
        for row in results:
            if not isinstance(row, dict):
                continue
            zone = str(row.get("zonename") or "").strip()
            if not zone:
                continue
            up = str(row.get("cri_level_up") or "")
            down = str(row.get("cri_level_down") or "")
            severity = _worst_cri_severity(up, down)
            if severity is None:
                continue

            detected_at = _parse_iso_utc(row.get("datetime"))
            zone_slug = zone.lower().replace(" ", "_").replace("/", "_")
            event_id = f"elia-cri-{zone_slug}-{detected_at.strftime('%Y%m%d')}-{severity}"
            if event_id in seen_ids:
                continue
            seen_ids.add(event_id)

            summary = (
                f"Elia Belgian grid zone '{zone}' reported elevated Congestion Risk Indicator "
                f"(up={up or 'unknown'}, down={down or 'unknown'}) affecting Antwerp industrial corridor."
            )
            events.append(
                RawDisruptionPayload(
                    source=self.source_name,
                    external_event_id=event_id[:160],
                    event_type="power_grid_stress",
                    summary=summary,
                    severity=severity,
                    logistics_node_name="Port of Antwerp",
                    hub_code="BEANR",
                    country="BE",
                    detected_at=detected_at,
                    metrics={
                        "zone": zone,
                        "cri_level_up": up,
                        "cri_level_down": down,
                        "cap_up": row.get("cap_up"),
                        "cap_down": row.get("cap_down"),
                    },
                    raw_payload=row,
                )
            )

        return events
