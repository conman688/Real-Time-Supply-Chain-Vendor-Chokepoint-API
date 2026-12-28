"""Reference mock connector matching the BaseConnector adapter contract.

Simulates the normalized payloads a ``reverse-api-engineer``-generated client
wrapper emits for shipping port dwell-time trackers and regional utility outage maps.
"""

from datetime import datetime, timezone

from app.connectors.base import BaseConnector
from app.schemas import RawDisruptionPayload


class MockPortTrackerConnector(BaseConnector):
    """Emits deterministic port congestion and power-grid telemetry samples."""

    source_name = "mock_port_tracker"
    connector_name = "MockPortTrackerConnector"

    def __init__(self, events: list[RawDisruptionPayload] | None = None) -> None:
        self._events = events

    async def fetch_events(self) -> list[RawDisruptionPayload]:
        if self._events is not None:
            return list(self._events)

        detected_at = datetime(2026, 12, 28, 15, 30, 0, tzinfo=timezone.utc)
        return [
            # Anomaly: dwell_days > 3.5 should be normalized into a DisruptionEvent.
            RawDisruptionPayload(
                source=self.source_name,
                external_event_id="rotterdam-berth-20261228-01",
                event_type="port_congestion",
                summary="Average container dwell time reached 4.6 days at Maasvlakte II terminals.",
                logistics_node_name="Port of Rotterdam",
                hub_code="NLRTM",
                country="NL",
                detected_at=detected_at,
                metrics={"dwell_days": 4.6, "anchored_vessels": 19},
                raw_payload={
                    "terminal": "Maasvlakte II",
                    "dwell_days": 4.6,
                    "anchored_vessels": 19,
                },
            ),
            # Anomaly: unplanned industrial substation outage should be ingested.
            RawDisruptionPayload(
                source=self.source_name,
                external_event_id="ercot-substation-20261228-02",
                event_type="power_outage",
                summary="Unplanned substation outage reduced industrial feeder capacity near Austin.",
                logistics_node_name="ERCOT Central Grid",
                hub_code="ERCOT-C",
                country="US",
                detected_at=detected_at,
                metrics={"unplanned_outage": True, "affected_mw": 140},
                raw_payload={
                    "grid_operator": "ERCOT",
                    "unplanned_outage": True,
                    "affected_mw": 140,
                },
            ),
            # Normal reading: dwell_days <= 3.5 should be skipped by live_ingestor anomaly rules.
            RawDisruptionPayload(
                source=self.source_name,
                external_event_id="la-berth-20261228-03",
                event_type="port_congestion",
                summary="Port of Los Angeles container dwell time nominal at 2.1 days.",
                logistics_node_name="Port of Los Angeles",
                hub_code="USLAX",
                country="US",
                detected_at=detected_at,
                metrics={"dwell_days": 2.1, "anchored_vessels": 3},
                raw_payload={
                    "terminal": "Pier 400",
                    "dwell_days": 2.1,
                    "anchored_vessels": 3,
                },
            ),
        ]
