"""Opt-in outbound webhook notifier for high-severity disruptions (Discord, Slack, generic)."""

from __future__ import annotations

import logging
from typing import Any

import httpx

from app.config import Settings, get_settings
from app.models import DisruptionEvent
from app.schemas import SEVERITY_RANK

logger = logging.getLogger(__name__)

_SEVERITY_COLOR: dict[str, int] = {
    "low": 0x3B82F6,
    "medium": 0xF59E0B,
    "high": 0xEA580C,
    "critical": 0xDC2626,
}


def detect_webhook_format(url: str, configured_format: str = "auto") -> str:
    """Resolve payload format for Discord, Slack, or generic JSON webhooks."""
    fmt = (configured_format or "auto").strip().lower()
    if fmt in {"discord", "slack", "generic"}:
        return fmt
    lower = url.lower()
    if "discord.com/api/webhooks" in lower or "discordapp.com/api/webhooks" in lower:
        return "discord"
    if "hooks.slack.com/" in lower:
        return "slack"
    return "generic"


def format_notification_payload(
    *,
    webhook_format: str,
    event: DisruptionEvent,
    node_name: str | None = None,
    company_name: str | None = None,
    affected_tickers: list[str] | None = None,
) -> dict[str, Any]:
    """Build a clean provider-specific JSON payload for an outbound alert."""
    tickers = affected_tickers or []
    location_label = node_name or company_name or "Global / Unlinked"
    ticker_text = ", ".join(tickers) if tickers else "none mapped"
    sev_upper = event.severity.upper()
    headline = f"[{sev_upper}] {event.event_type} — {location_label}"

    if webhook_format == "discord":
        return {
            "username": "Chokepoint Radar",
            "embeds": [
                {
                    "title": headline[:256],
                    "description": event.summary[:4000],
                    "color": _SEVERITY_COLOR.get(event.severity, 0xF59E0B),
                    "fields": [
                        {"name": "Affected Tickers", "value": ticker_text[:1024], "inline": True},
                        {"name": "Source", "value": event.source[:256], "inline": True},
                    ],
                    "timestamp": event.detected_at.isoformat(),
                }
            ],
        }

    if webhook_format == "slack":
        return {
            "text": f"*{headline}*\n{event.summary}\n*Tickers:* {ticker_text} | *Source:* `{event.source}`",
        }

    return {
        "event_id": event.id,
        "severity": event.severity,
        "event_type": event.event_type,
        "summary": event.summary,
        "source": event.source,
        "external_event_id": event.external_event_id,
        "logistics_node": node_name,
        "affected_company": company_name,
        "affected_tickers": tickers,
        "detected_at": event.detected_at.isoformat(),
    }


async def send_alert_notification(
    event: DisruptionEvent,
    *,
    settings: Settings | None = None,
    node_name: str | None = None,
    company_name: str | None = None,
    affected_tickers: list[str] | None = None,
    client: httpx.AsyncClient | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> bool:
    """Send an outbound alert if configured and severity meets threshold.

    Returns ``True`` when delivered successfully, ``False`` when skipped or failed.
    Never raises on network/webhook errors so ingestion runs stay resilient.
    """
    cfg = settings or get_settings()
    url = (cfg.alert_webhook_url or "").strip()
    if not url:
        return False

    min_rank = SEVERITY_RANK.get(cfg.alert_min_severity.strip().lower(), SEVERITY_RANK["high"])
    if SEVERITY_RANK.get(event.severity, 0) < min_rank:
        return False

    fmt = detect_webhook_format(url, cfg.alert_webhook_format)
    body = format_notification_payload(
        webhook_format=fmt,
        event=event,
        node_name=node_name,
        company_name=company_name,
        affected_tickers=affected_tickers,
    )

    owns_client = client is None
    http_client = client or httpx.AsyncClient(
        timeout=min(cfg.http_timeout_seconds, 10.0),
        transport=transport,
    )
    try:
        resp = await http_client.post(url, json=body)
        resp.raise_for_status()
        return True
    except Exception as exc:
        logger.warning("Failed to deliver outbound alert notification (%s): %s", fmt, exc)
        return False
    finally:
        if owns_client:
            await http_client.aclose()
