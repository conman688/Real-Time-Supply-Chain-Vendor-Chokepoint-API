"""Zero-key NOAA/NWS active weather alerts connector."""

from __future__ import annotations

import hashlib
import logging
import re
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from typing import Any

import httpx

from app.config import Settings, get_settings
from app.connectors.base import BaseConnector
from app.schemas import RawDisruptionPayload, SeverityLevel

logger = logging.getLogger(__name__)

NWS_ALERTS_ACTIVE_URL = "https://api.weather.gov/alerts/active"

DEFAULT_NWS_NODES: tuple[dict[str, Any], ...] = (
    {
        "logistics_node_name": "Port of Los Angeles",
        "hub_code": "USLAX",
        "country": "US",
        "lat": "33.7361",
        "lon": "-118.2630",
    },
    {
        "logistics_node_name": "ERCOT Central Grid",
        "hub_code": "ERCOT-C",
        "country": "US",
        "lat": "30.2672",
        "lon": "-97.7431",
    },
)

NWS_SEVERITY_MAP: dict[str, SeverityLevel] = {
    "extreme": "critical",
    "severe": "high",
    "moderate": "medium",
    "minor": "low",
}

SKIPPED_MESSAGE_TYPES: frozenset[str] = frozenset({"cancel", "ack", "error"})

_MAX_EXTERNAL_EVENT_ID_LEN = 160
_MAX_EVENT_TYPE_LEN = 80
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_ID_PREFIX_RE = re.compile(r"[^a-z0-9_-]+")


class _SyncToAsyncByteStream(httpx.AsyncByteStream):
    """Adapts a synchronous httpx.SyncByteStream for use with httpx.AsyncClient."""

    def __init__(self, stream: httpx.SyncByteStream) -> None:
        self._stream = stream

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self._stream:
            yield chunk

    async def aclose(self) -> None:
        self._stream.close()


class _SyncToAsyncTransport(httpx.AsyncBaseTransport):
    """Adapts a synchronous httpx.BaseTransport for use with httpx.AsyncClient."""

    def __init__(self, transport: httpx.BaseTransport) -> None:
        self._transport = transport

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        response = self._transport.handle_request(request)
        if isinstance(response.stream, httpx.AsyncByteStream):
            return response
        return httpx.Response(
            status_code=response.status_code,
            headers=response.headers,
            stream=_SyncToAsyncByteStream(response.stream),
            request=getattr(response, "_request", None),
            extensions=response.extensions,
            history=response.history,
        )

    async def aclose(self) -> None:
        self._transport.close()


def _coerce_async_transport(
    transport: httpx.AsyncBaseTransport | httpx.BaseTransport | None,
) -> httpx.AsyncBaseTransport | None:
    if transport is None:
        return None
    if isinstance(transport, httpx.AsyncBaseTransport):
        return transport
    if isinstance(transport, httpx.BaseTransport):
        return _SyncToAsyncTransport(transport)
    raise TypeError(f"Unsupported transport type: {type(transport).__name__}")


def _format_coord(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()
    return str(value).strip()


def _normalize_event_type(raw_event: str) -> str:
    slug = _NON_ALNUM_RE.sub("_", raw_event.lower()).strip("_")
    if not slug:
        return "weather_alert"
    bounded = slug[:_MAX_EVENT_TYPE_LEN].rstrip("_")
    return bounded or "weather_alert"


def _bound_external_event_id(
    raw_id: str,
    *,
    hub_code: str | None,
    node_name: str | None,
    raw_event: str,
    sent_raw: str,
    headline: str,
    area_desc: str,
    description: str = "",
    effective_raw: str = "",
) -> str:
    if raw_id:
        if len(raw_id) <= _MAX_EXTERNAL_EVENT_ID_LEN:
            return raw_id
        digest = hashlib.sha256(raw_id.encode("utf-8")).hexdigest()[:32]
        return f"{raw_id[:127]}-{digest}"

    canonical = "|".join(
        [
            hub_code or node_name or "",
            raw_event,
            sent_raw,
            effective_raw,
            headline,
            description,
            area_desc,
        ]
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]
    max_prefix_len = _MAX_EXTERNAL_EVENT_ID_LEN - len("nws--") - len(digest)
    prefix = (
        _ID_PREFIX_RE.sub("-", (hub_code or node_name or "node").lower())
        .strip("-")[:max_prefix_len]
        .strip("-")
        or "node"
    )
    return f"nws-{prefix}-{digest}"


def _parse_utc_datetime(raw_value: Any, fallback_value: Any = None) -> datetime:
    for candidate in (raw_value, fallback_value):
        if isinstance(candidate, str) and candidate.strip():
            try:
                parsed = datetime.fromisoformat(candidate.strip())
            except ValueError:
                continue
            if parsed.tzinfo is None:
                return parsed.replace(tzinfo=timezone.utc)
            return parsed.astimezone(timezone.utc)
    return datetime.now(timezone.utc)


def _build_summary(
    *,
    headline: str,
    description: str,
    raw_event: str,
    area_desc: str,
    node_label: str,
) -> str:
    if headline:
        return headline
    if description:
        return description
    if raw_event and area_desc:
        return f"{raw_event} ({area_desc})"
    if raw_event:
        return raw_event
    if area_desc:
        return f"Active NWS weather alert ({area_desc})"
    return f"Active NWS weather alert for {node_label}"


class NWSWeatherAlertsConnector(BaseConnector):
    """Fetches active NOAA/NWS weather alerts for monitored US logistics and grid nodes."""

    source_name = "nws_weather_alerts"
    connector_name = "NWSWeatherAlertsConnector"

    def __init__(
        self,
        nodes: list[dict[str, Any]] | None = None,
        *,
        client: httpx.AsyncClient | None = None,
        transport: httpx.AsyncBaseTransport | httpx.BaseTransport | None = None,
        settings: Settings | None = None,
    ) -> None:
        self._nodes = (
            [dict(node) for node in nodes]
            if nodes is not None
            else [dict(node) for node in DEFAULT_NWS_NODES]
        )
        self._client = client
        self._transport = transport
        self._settings = settings or get_settings()

    def _build_headers(self) -> dict[str, str]:
        return {
            "User-Agent": self._settings.http_user_agent,
            "Accept": "application/geo+json",
        }

    async def fetch_events(self) -> list[RawDisruptionPayload]:
        headers = self._build_headers()

        if self._client is not None:
            return await self._fetch_all_nodes(self._client, headers)

        async_transport = _coerce_async_transport(self._transport)
        async with httpx.AsyncClient(
            transport=async_transport,
            timeout=self._settings.http_timeout_seconds,
        ) as client:
            return await self._fetch_all_nodes(client, headers)

    async def _fetch_all_nodes(
        self,
        client: httpx.AsyncClient,
        headers: dict[str, str],
    ) -> list[RawDisruptionPayload]:
        events: list[RawDisruptionPayload] = []
        seen_ids: set[str] = set()

        for node in self._nodes:
            lat = _format_coord(node.get("lat"))
            lon = _format_coord(node.get("lon"))
            logistics_node_name = (
                str(node.get("logistics_node_name") or "").strip()
                or str(node.get("name") or "").strip()
                or None
            )
            hub_code = str(node.get("hub_code") or "").strip() or None
            country_raw = str(node.get("country") or "US").strip().upper()
            country = country_raw if len(country_raw) == 2 else "US"
            node_label = logistics_node_name or hub_code or f"{lat},{lon}"

            if not lat or not lon:
                logger.warning("Skipping NWS node %r due to missing lat/lon coordinates.", node_label)
                continue

            url = f"{NWS_ALERTS_ACTIVE_URL}?point={lat},{lon}"
            try:
                response = await client.get(url, headers=headers)
                response.raise_for_status()
                payload = response.json()
            except (httpx.HTTPError, ValueError) as exc:
                logger.warning("Failed to fetch NWS alerts for %s (%s): %s", node_label, url, exc)
                continue

            if not isinstance(payload, dict):
                logger.warning(
                    "Unexpected non-object NWS response for %s (%s): %s",
                    node_label,
                    url,
                    type(payload).__name__,
                )
                continue

            features = payload.get("features")
            if not isinstance(features, list):
                logger.warning(
                    "Missing or non-list 'features' in NWS response for %s (%s).",
                    node_label,
                    url,
                )
                continue

            for feature in features:
                if not isinstance(feature, dict):
                    continue
                props = feature.get("properties")
                if not isinstance(props, dict):
                    continue

                status_raw = str(props.get("status") or "").strip()
                if status_raw.lower() != "actual":
                    continue

                message_type_raw = str(props.get("messageType") or "").strip()
                if message_type_raw.lower() in SKIPPED_MESSAGE_TYPES:
                    continue

                raw_severity = str(props.get("severity") or "").strip()
                severity = NWS_SEVERITY_MAP.get(raw_severity.lower(), "low")

                raw_event = str(props.get("event") or "").strip()
                event_type = _normalize_event_type(raw_event)

                headline = str(props.get("headline") or "").strip()
                description = str(props.get("description") or "").strip()
                area_desc = str(props.get("areaDesc") or "").strip()
                sent_raw = str(props.get("sent") or "").strip()
                effective_raw = str(props.get("effective") or "").strip()

                prop_id = str(props.get("id") or "").strip()
                feat_id = str(feature.get("id") or "").strip()
                raw_id = prop_id or feat_id
                external_event_id = _bound_external_event_id(
                    raw_id,
                    hub_code=hub_code,
                    node_name=logistics_node_name,
                    raw_event=raw_event,
                    sent_raw=sent_raw,
                    headline=headline,
                    area_desc=area_desc,
                    description=description,
                    effective_raw=effective_raw,
                )

                if external_event_id in seen_ids:
                    continue
                seen_ids.add(external_event_id)

                summary = _build_summary(
                    headline=headline,
                    description=description,
                    raw_event=raw_event,
                    area_desc=area_desc,
                    node_label=node_label,
                )
                detected_at = _parse_utc_datetime(props.get("sent"), props.get("effective"))

                events.append(
                    RawDisruptionPayload(
                        source=self.source_name,
                        event_type=event_type,
                        summary=summary,
                        severity=severity,
                        external_event_id=external_event_id,
                        logistics_node_name=logistics_node_name,
                        hub_code=hub_code,
                        country=country,
                        detected_at=detected_at,
                        metrics={
                            "nws_severity": raw_severity or "Unknown",
                            "nws_event": raw_event or "Weather Alert",
                            "message_type": message_type_raw or "Alert",
                            "point": f"{lat},{lon}",
                        },
                        raw_payload={
                            "source_url": url,
                            "alert_id": raw_id or external_event_id,
                            "status": props.get("status"),
                            "messageType": props.get("messageType"),
                            "severity": props.get("severity"),
                            "event": props.get("event"),
                            "headline": props.get("headline"),
                            "description": props.get("description"),
                            "areaDesc": props.get("areaDesc"),
                            "sent": props.get("sent"),
                            "effective": props.get("effective"),
                            "expires": props.get("expires"),
                            "urgency": props.get("urgency"),
                            "certainty": props.get("certainty"),
                            "point": f"{lat},{lon}",
                        },
                    )
                )

        return events
