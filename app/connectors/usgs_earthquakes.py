"""Zero-key global USGS earthquakes GeoJSON connector implementing BaseConnector."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import httpx

from app.config import Settings, get_settings
from app.connectors.base import BaseConnector
from app.schemas import RawDisruptionPayload, SeverityLevel

USGS_EARTHQUAKES_URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/4.5_day.geojson"


@dataclass(frozen=True, slots=True)
class MonitoredSeismicNode:
    name: str
    hub_code: str
    country: str
    latitude: float
    longitude: float
    radius_km: float = 250.0


DEFAULT_SEISMIC_NODES: tuple[MonitoredSeismicNode, ...] = (
    MonitoredSeismicNode("Port of Kaohsiung", "TWKHH", "TW", 22.6163, 120.2896, 250.0),
    MonitoredSeismicNode("Hsinchu Science Park", "TWHSP", "TW", 24.7824, 121.0063, 250.0),
    MonitoredSeismicNode("Port of Yokohama", "JPYOK", "JP", 35.4437, 139.6380, 250.0),
    MonitoredSeismicNode("Port of Shanghai", "CNSHA", "CN", 31.2304, 121.4737, 300.0),
    MonitoredSeismicNode("Port of Yantian", "CNYTN", "CN", 22.5736, 114.2690, 300.0),
    MonitoredSeismicNode("Port of Los Angeles", "USLAX", "US", 33.7361, -118.2630, 250.0),
    MonitoredSeismicNode("ERCOT Central Grid", "ERCOT-C", "US", 30.2672, -97.7431, 300.0),
    MonitoredSeismicNode("Port of Rotterdam", "NLRTM", "NL", 51.9244, 4.4777, 300.0),
    MonitoredSeismicNode("Port of Busan", "KRPUS", "KR", 35.1028, 129.0403, 250.0),
    MonitoredSeismicNode("Port of Singapore", "SGSIN", "SG", 1.2644, 103.8220, 300.0),
    MonitoredSeismicNode("Penang Semiconductor Hub", "MYPEN", "MY", 5.3292, 100.2819, 250.0),
    MonitoredSeismicNode("Hyderabad Pharma Corridor", "INHYD", "IN", 17.3850, 78.4867, 250.0),
    MonitoredSeismicNode("Port of Antwerp", "BEANR", "BE", 51.2667, 4.4000, 300.0),
    MonitoredSeismicNode("Port of Savannah", "USSAV", "US", 32.0809, -81.0912, 250.0),
)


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


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in kilometers between two WGS84 points."""
    earth_radius_km = 6371.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lon2 - lon1)
    a = (
        math.sin(d_phi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2.0) ** 2
    )
    return 2.0 * earth_radius_km * math.asin(min(1.0, math.sqrt(a)))


def _classify_quake_severity(
    *,
    mag: float,
    alert: str | None,
    tsunami: int,
) -> SeverityLevel:
    alert_norm = (alert or "").strip().lower()
    if alert_norm == "red" or mag >= 7.0 or (tsunami == 1 and mag >= 6.5):
        return "critical"
    if alert_norm == "orange" or mag >= 6.0 or tsunami == 1:
        return "high"
    if alert_norm == "yellow" or mag >= 5.2:
        return "medium"
    return "low"


def _find_nearest_node(
    lat: float,
    lon: float,
    nodes: tuple[MonitoredSeismicNode, ...],
) -> tuple[MonitoredSeismicNode, float] | None:
    nearest: MonitoredSeismicNode | None = None
    nearest_dist = float("inf")
    for node in nodes:
        dist = haversine_km(lat, lon, node.latitude, node.longitude)
        if dist <= node.radius_km and dist < nearest_dist:
            nearest = node
            nearest_dist = dist
    if nearest is None:
        return None
    return nearest, round(nearest_dist, 1)


class USGSEarthquakesConnector(BaseConnector):
    """Fetches global M4.5+ earthquakes and maps nearby events to chokepoint nodes."""

    source_name = "usgs_earthquakes"
    connector_name = "USGSEarthquakesConnector"

    def __init__(
        self,
        *,
        settings: Settings | None = None,
        url: str = USGS_EARTHQUAKES_URL,
        nodes: tuple[MonitoredSeismicNode, ...] = DEFAULT_SEISMIC_NODES,
        client: httpx.AsyncClient | None = None,
        transport: httpx.AsyncBaseTransport | httpx.BaseTransport | None = None,
    ) -> None:
        self._settings = settings or get_settings()
        self._url = url
        self._nodes = nodes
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
        features = payload.get("features")
        if not isinstance(features, list):
            return []

        events: list[RawDisruptionPayload] = []
        for feature in features:
            if not isinstance(feature, dict):
                continue
            props = feature.get("properties")
            geometry = feature.get("geometry")
            if not isinstance(props, dict) or not isinstance(geometry, dict):
                continue
            coords = geometry.get("coordinates")
            if not isinstance(coords, list) or len(coords) < 2:
                continue

            lon, lat = coords[0], coords[1]
            if not isinstance(lat, (int, float)) or not isinstance(lon, (int, float)):
                continue

            match = _find_nearest_node(float(lat), float(lon), self._nodes)
            if match is None:
                continue
            node, dist_km = match

            raw_mag = props.get("mag")
            mag = float(raw_mag) if isinstance(raw_mag, (int, float)) else 0.0
            tsunami = int(props.get("tsunami") or 0)
            alert = str(props.get("alert")) if props.get("alert") else None
            severity = _classify_quake_severity(mag=mag, alert=alert, tsunami=tsunami)

            raw_time = props.get("time")
            if isinstance(raw_time, (int, float)):
                detected_at = datetime.fromtimestamp(float(raw_time) / 1000.0, tz=timezone.utc)
            else:
                detected_at = datetime.now(timezone.utc)

            event_id = str(feature.get("id") or "").strip() or None
            title = str(props.get("title") or f"M {mag:.1f} earthquake near {node.name}").strip()
            detail_url = str(props.get("url") or "").strip()
            tsunami_note = " (tsunami flag active)" if tsunami == 1 else ""
            summary = f"{title} — {dist_km:.1f} km from {node.name}{tsunami_note}"
            if detail_url:
                summary = f"{summary} [{detail_url}]"

            events.append(
                RawDisruptionPayload(
                    source=self.source_name,
                    external_event_id=event_id[:160] if event_id else None,
                    event_type="earthquake",
                    summary=summary,
                    severity=severity,
                    logistics_node_name=node.name,
                    hub_code=node.hub_code,
                    country=node.country,
                    detected_at=detected_at,
                    metrics={
                        "magnitude": mag,
                        "distance_km": dist_km,
                        "tsunami": bool(tsunami),
                        "pager_alert": alert,
                    },
                    raw_payload={
                        "id": event_id,
                        "place": props.get("place"),
                        "url": detail_url or None,
                        "coordinates": coords,
                        "properties": props,
                    },
                )
            )

        return events
