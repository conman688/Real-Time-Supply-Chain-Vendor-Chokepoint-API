"""Zero-key Taiwan Port of Kaohsiung (TIPC) live vessel & anchorage connector.

Source: Taiwan International Ports Corporation (TIPC) official Open Data XML feeds:
- ``type=04``: 高雄港移錨預報 (anchorage / waiting shift forecast)
- ``type=05``: 高雄港進港預報次序 (arrival forecast order)

No API key, cookies, or login required. Feeds are BIG5-encoded XML updated every ~10 min.
"""

from __future__ import annotations

import xml.etree.ElementTree as ET
from datetime import datetime, timezone

import httpx

from app.config import Settings, get_settings
from app.connectors.base import BaseConnector
from app.schemas import RawDisruptionPayload, SeverityLevel

TIPC_OPENDATA_BASE_URL = "https://tpnet.twport.com.tw/IFAWeb/Reports/OpenData/GetOpenData"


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


def _decode_tipc_xml(raw_bytes: bytes) -> ET.Element:
    """Decode BIG5 (or UTF-8 fallback) TIPC XML safely into an ElementTree root."""
    try:
        text = raw_bytes.decode("big5", errors="replace")
    except LookupError:
        text = raw_bytes.decode("utf-8", errors="replace")
    normalized = text.replace('encoding="BIG5"', 'encoding="UTF-8"').replace(
        'encoding="big5"', 'encoding="UTF-8"'
    )
    return ET.fromstring(normalized)


def _count_ships(root: ET.Element) -> tuple[int, int]:
    """Return ``(total_ships, container_ships)`` from a TIPC ``OPEN_DATA`` XML tree."""
    ships = root.findall(".//SHIP")
    total = len(ships)
    container = 0
    for ship in ships:
        type_name = (ship.findtext("SHIP_TYPE_NAME") or "").upper()
        type_code = (ship.findtext("SHIP_TYPE") or "").upper()
        if "貨櫃" in type_name or "CONTAINER" in type_name or type_code.startswith("C1"):
            container += 1
    return total, container


def _classify_kaohsiung_severity(
    *,
    anchorage_count: int,
    arrival_count: int,
    anchorage_threshold: int,
    arrival_threshold: int,
) -> SeverityLevel | None:
    if (
        anchorage_count >= int(anchorage_threshold * 1.8)
        or arrival_count >= int(arrival_threshold * 1.8)
    ):
        return "critical"
    if (
        anchorage_count >= int(anchorage_threshold * 1.4)
        or arrival_count >= int(arrival_threshold * 1.4)
    ):
        return "high"
    if anchorage_count >= anchorage_threshold or arrival_count >= arrival_threshold:
        return "medium"
    return None


class TWPortKaohsiungConnector(BaseConnector):
    """Monitors live anchorage & arrival congestion at Port of Kaohsiung (TWKHH)."""

    source_name = "twport_kaohsiung"
    connector_name = "TWPortKaohsiungConnector"

    def __init__(
        self,
        *,
        settings: Settings | None = None,
        base_url: str = TIPC_OPENDATA_BASE_URL,
        client: httpx.AsyncClient | None = None,
        transport: httpx.AsyncBaseTransport | httpx.BaseTransport | None = None,
    ) -> None:
        self._settings = settings or get_settings()
        self._base_url = base_url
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
        headers = {"User-Agent": self._settings.http_user_agent}
        client, should_close = self._build_client()
        try:
            anch_resp = await client.get(
                self._base_url,
                params={"port": "KHH", "type": "04"},
                headers=headers,
            )
            anch_resp.raise_for_status()
            arr_resp = await client.get(
                self._base_url,
                params={"port": "KHH", "type": "05"},
                headers=headers,
            )
            arr_resp.raise_for_status()
        finally:
            if should_close:
                await client.aclose()

        anch_root = _decode_tipc_xml(anch_resp.content)
        arr_root = _decode_tipc_xml(arr_resp.content)
        anch_total, anch_container = _count_ships(anch_root)
        arr_total, arr_container = _count_ships(arr_root)

        severity = _classify_kaohsiung_severity(
            anchorage_count=anch_total,
            arrival_count=arr_total,
            anchorage_threshold=self._settings.kaohsiung_anchorage_warning_vessels,
            arrival_threshold=self._settings.kaohsiung_arrival_warning_vessels,
        )
        if severity is None:
            return []

        now_utc = datetime.now(timezone.utc)
        event_id = f"twkhh-queue-{now_utc.strftime('%Y%m%d')}-{severity}"
        summary = (
            f"Port of Kaohsiung live queue surge: {anch_total} vessels on anchorage shift "
            f"({anch_container} container) and {arr_total} arrival forecasts "
            f"({arr_container} container). Source: TIPC Open Data."
        )

        return [
            RawDisruptionPayload(
                source=self.source_name,
                external_event_id=event_id,
                event_type="port_congestion",
                summary=summary,
                severity=severity,
                logistics_node_name="Port of Kaohsiung",
                hub_code="TWKHH",
                country="TW",
                detected_at=now_utc,
                metrics={
                    "anchored_vessels": anch_total,
                    "anchored_container_vessels": anch_container,
                    "arrival_forecast_vessels": arr_total,
                    "arrival_container_vessels": arr_container,
                },
                raw_payload={
                    "port": "KHH",
                    "anchorage_count": anch_total,
                    "arrival_forecast_count": arr_total,
                },
            )
        ]
