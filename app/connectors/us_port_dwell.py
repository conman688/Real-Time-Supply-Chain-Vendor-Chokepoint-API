"""Zero-key U.S. port congestion & container dwell connector via The Dwell Data API.

Source: https://the-dwell.com/api/v1/latest.json (open public JSON, no API key required;
data sourced from BTS / MARAD / Marine Exchange / PMSA / Georgia Ports Authority).
Every emitted event includes attribution and its canonical ``page_url``.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any

import httpx

from app.config import Settings, get_settings
from app.connectors.base import BaseConnector
from app.schemas import RawDisruptionPayload, SeverityLevel

THE_DWELL_LATEST_URL = "https://the-dwell.com/api/v1/latest.json"

_SERIES_TO_NODE: dict[str, tuple[str, str]] = {
    "port/la-long-beach": ("Port of Los Angeles", "USLAX"),
    "port/savannah": ("Port of Savannah", "USSAV"),
    "boxdwell/la-long-beach-average-dwell": ("Port of Los Angeles", "USLAX"),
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


def _parse_data_date(raw_date: Any) -> datetime:
    if isinstance(raw_date, str):
        text = raw_date.strip()
        if len(text) == 10:
            try:
                d = date.fromisoformat(text)
                return datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
            except ValueError:
                pass
        if len(text) == 7 and "-" in text:
            try:
                year_s, month_s = text.split("-", 1)
                return datetime(int(year_s), int(month_s), 1, tzinfo=timezone.utc)
            except ValueError:
                pass
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
            return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)
        except ValueError:
            pass
    return datetime.now(timezone.utc)


def _queue_severity(vessels: int, warning_threshold: int) -> SeverityLevel | None:
    if vessels < warning_threshold:
        return None
    if vessels >= warning_threshold * 3:
        return "critical"
    if vessels >= warning_threshold * 2:
        return "high"
    return "medium"


class USPortDwellConnector(BaseConnector):
    """Fetches real U.S. port container dwell days and vessel queues from The Dwell."""

    source_name = "us_port_dwell"
    connector_name = "USPortDwellConnector"

    def __init__(
        self,
        *,
        settings: Settings | None = None,
        url: str = THE_DWELL_LATEST_URL,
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
        series_list = payload.get("data")
        if not isinstance(series_list, list):
            return []

        events: list[RawDisruptionPayload] = []
        for item in series_list:
            if not isinstance(item, dict):
                continue
            series_id = str(item.get("id") or "").strip()
            mapping = _SERIES_TO_NODE.get(series_id)
            if mapping is None:
                continue
            node_name, hub_code = mapping
            page_url = str(item.get("page_url") or "https://the-dwell.com").strip()
            data_through = str(item.get("data_through") or "").strip()
            detected_at = _parse_data_date(data_through)
            values = item.get("values") if isinstance(item.get("values"), list) else []

            if series_id == "boxdwell/la-long-beach-average-dwell":
                truck_dwell: float | None = None
                rail_dwell: float | None = None
                for v in values:
                    if not isinstance(v, dict):
                        continue
                    label = str(v.get("series") or "").lower()
                    raw_val = v.get("value")
                    if isinstance(raw_val, (int, float)):
                        if "truck" in label:
                            truck_dwell = float(raw_val)
                        elif "rail" in label:
                            rail_dwell = float(raw_val)

                # Keep truck dwell as metrics["dwell_days"] for threshold/API consistency
                # while explicitly flagging elevated rail dwell and monthly data age/staleness.
                primary_dwell = truck_dwell if truck_dwell is not None else rail_dwell
                if primary_dwell is None:
                    continue
                age_days = max(0, (datetime.now(timezone.utc) - detected_at).days)
                is_stale = age_days > 45
                rail_elevated = (
                    rail_dwell is not None
                    and rail_dwell >= self._settings.port_critical_dwell_threshold_days
                )
                rail_note = ""
                if rail_dwell is not None:
                    rail_note = (
                        f", rail dwell {rail_dwell:.2f} days (ELEVATED)"
                        if rail_elevated
                        else f", rail dwell {rail_dwell:.2f} days"
                    )
                stale_note = f" [stale: {age_days}d old]" if is_stale else ""
                summary = (
                    f"{node_name} average container dwell: {primary_dwell:.2f} days (truck)"
                    f"{rail_note} (as of {data_through or 'latest'}){stale_note}. "
                    f"Source: The Dwell ({page_url})"
                )
                explicit_severity: SeverityLevel | None = None
                if rail_elevated:
                    explicit_severity = "medium" if is_stale else "high"
                events.append(
                    RawDisruptionPayload(
                        source=self.source_name,
                        external_event_id=f"dwell-{hub_code.lower()}-{data_through or 'latest'}",
                        event_type="port_congestion",
                        summary=summary,
                        severity=explicit_severity,
                        logistics_node_name=node_name,
                        hub_code=hub_code,
                        country="US",
                        detected_at=detected_at,
                        metrics={
                            "dwell_days": primary_dwell,
                            "truck_dwell_days": truck_dwell,
                            "rail_dwell_days": rail_dwell,
                            "rail_elevated": rail_elevated,
                            "age_days": age_days,
                            "is_stale": is_stale,
                        },
                        raw_payload={
                            "id": series_id,
                            "data_through": data_through,
                            "page_url": page_url,
                            "attribution": "The Dwell (the-dwell.com)",
                            "age_days": age_days,
                            "is_stale": is_stale,
                            "values": values,
                        },
                    )
                )
                continue

            # Vessel queue series (port/la-long-beach, port/savannah).
            vessels: int | None = None
            for v in values:
                if isinstance(v, dict) and isinstance(v.get("value"), (int, float)):
                    vessels = int(v["value"])
                    break
            if vessels is None:
                continue

            severity = _queue_severity(vessels, self._settings.port_queue_warning_vessels)
            if severity is None:
                continue

            summary = (
                f"{node_name} has {vessels} container vessels awaiting berth "
                f"(as of {data_through or 'latest'}). Source: The Dwell ({page_url})"
            )
            events.append(
                RawDisruptionPayload(
                    source=self.source_name,
                    external_event_id=f"queue-{hub_code.lower()}-{data_through or 'latest'}",
                    event_type="port_congestion",
                    summary=summary,
                    severity=severity,
                    logistics_node_name=node_name,
                    hub_code=hub_code,
                    country="US",
                    detected_at=detected_at,
                    metrics={"anchored_vessels": vessels},
                    raw_payload={
                        "id": series_id,
                        "data_through": data_through,
                        "page_url": page_url,
                        "attribution": "The Dwell (the-dwell.com)",
                        "headline": item.get("headline"),
                    },
                )
            )

        return events
