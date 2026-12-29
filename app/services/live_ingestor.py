"""Orchestrator for BaseConnector ingestion, anomaly normalization, and CLI runs."""

import argparse
import asyncio
import inspect
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import Settings, get_settings
from app.connectors import (
    BaseConnector,
    ERCOTGridStatusConnector,
    EliaGridCongestionConnector,
    MockPortTrackerConnector,
    NWSWeatherAlertsConnector,
    SECEdgarFilingsConnector,
    TWPortKaohsiungConnector,
    USGSEarthquakesConnector,
    USPortDwellConnector,
)
from app.database import dispose_engine, get_session_factory, init_db
from app.models import Company, DisruptionEvent, IngestionRun, LogisticsNode
from app.schemas import RawDisruptionPayload, SeverityLevel, WebhookIngestRequest
from app.services.alert_notifier import send_alert_notification
from app.services.entity_resolver import resolve_entities_with_confidence


CONNECTOR_REGISTRY: dict[str, type[BaseConnector]] = {
    "mock_port_tracker": MockPortTrackerConnector,
    "nws_weather_alerts": NWSWeatherAlertsConnector,
    "sec_edgar_filings": SECEdgarFilingsConnector,
    "ercot_grid_status": ERCOTGridStatusConnector,
    "usgs_earthquakes": USGSEarthquakesConnector,
    "us_port_dwell": USPortDwellConnector,
    "twport_kaohsiung": TWPortKaohsiungConnector,
    "elia_grid_congestion": EliaGridCongestionConnector,
}


def _instantiate_connector(
    connector_cls: type[BaseConnector],
    settings: Settings,
) -> BaseConnector:
    sig = inspect.signature(connector_cls)
    params = sig.parameters
    accepts_settings = (
        "settings" in params
        and params["settings"].kind
        in (
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        )
    ) or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
    if accepts_settings:
        return connector_cls(settings=settings)
    return connector_cls()


def build_default_connectors(
    settings: Settings | None = None,
    connector_names: list[str] | None = None,
) -> list[BaseConnector]:
    """Instantiate connectors from explicit names or settings.enabled_connectors.

    Add ``reverse-api-engineer`` client adapters to ``CONNECTOR_REGISTRY`` after
    wrapping them in ``BaseConnector`` subclasses under ``app/connectors/``.
    """
    cfg = settings or get_settings()
    if connector_names is not None:
        raw_names = [name.strip() for name in connector_names if name.strip()]
    else:
        raw_names = [part.strip() for part in cfg.enabled_connectors.split(",") if part.strip()]

    # Deduplicate while preserving order so repeated flags/entries run once.
    selected_names = list(dict.fromkeys(raw_names))

    connectors: list[BaseConnector] = []
    for name in selected_names:
        connector_cls = CONNECTOR_REGISTRY.get(name)
        if connector_cls is None:
            available = ", ".join(CONNECTOR_REGISTRY.keys())
            raise ValueError(f"Unknown connector '{name}'. Available connectors: {available}")
        connectors.append(_instantiate_connector(connector_cls, cfg))
    return connectors


def classify_anomaly_severity(
    payload: RawDisruptionPayload,
    settings: Settings | None = None,
) -> SeverityLevel | None:
    """Normalize a candidate payload into a severity level, or None if nominal."""
    cfg = settings or get_settings()
    metrics = payload.metrics or {}

    if "dwell_days" in metrics:
        dwell_days = float(metrics["dwell_days"])
        rail_dwell = float(metrics.get("rail_dwell_days") or 0.0)
        effective_dwell = max(dwell_days, rail_dwell)
        if effective_dwell <= cfg.port_dwell_threshold_days:
            return None
        if metrics.get("is_stale") is True:
            return "medium"
        if effective_dwell >= cfg.port_critical_dwell_threshold_days:
            return "critical"
        if effective_dwell >= cfg.port_high_dwell_threshold_days:
            return "high"
        return "medium"

    if metrics.get("unplanned_outage") is True:
        affected_mw = float(metrics.get("affected_mw", 0) or 0)
        if affected_mw >= 300:
            return "critical"
        if affected_mw >= 100:
            return "high"
        return "medium"

    if payload.severity is not None:
        return payload.severity

    # Default severity for unstructured alerts or non-metric anomalies.
    return "medium"


def infer_event_type_and_severity(req: WebhookIngestRequest) -> tuple[str, SeverityLevel]:
    """Infer structured event_type and severity for raw unstructured webhooks."""
    text = (req.summary or req.text or "").lower()

    event_type = req.event_type
    if not event_type:
        if any(k in text for k in ("typhoon", "port", "vessel", "dwell", "congestion", "berth")):
            event_type = "port_congestion"
        elif any(k in text for k in ("outage", "blackout", "substation", "grid", "power")):
            event_type = "power_outage"
        elif any(k in text for k in ("customs", "tariff", "manifest", "inspection")):
            event_type = "customs_delay"
        elif any(k in text for k in ("permit", "safety", "chemical", "shutdown")):
            event_type = "regulatory_shutdown"
        else:
            event_type = "operational_disruption"

    severity: SeverityLevel
    if req.severity is not None:
        severity = req.severity
    elif any(k in text for k in ("critical", "halt", "force majeure", "shutdown", "explosion")):
        severity = "critical"
    elif any(k in text for k in ("severe", "high", "typhoon", "outage", "major")):
        severity = "high"
    elif any(k in text for k in ("minor", "low", "advisory")):
        severity = "low"
    else:
        severity = "medium"

    return event_type, severity


async def resolve_entities(
    session: AsyncSession,
    *,
    logistics_node_name: str | None = None,
    hub_code: str | None = None,
    company_name: str | None = None,
    ticker: str | None = None,
    free_text: str | None = None,
) -> tuple[LogisticsNode | None, Company | None]:
    """Match an incoming disruption to existing LogisticsNode and Company rows."""
    result = await resolve_entities_with_confidence(
        session,
        logistics_node_name=logistics_node_name,
        hub_code=hub_code,
        company_name=company_name,
        ticker=ticker,
        free_text=free_text,
    )
    return result.node, result.company


async def persist_disruption(
    session: AsyncSession,
    *,
    payload: RawDisruptionPayload,
    severity: SeverityLevel,
) -> tuple[DisruptionEvent, bool]:
    """Persist a normalized disruption event idempotently.

    Returns ``(event, created)``.
    """
    if payload.external_event_id:
        existing_res = await session.execute(
            select(DisruptionEvent).where(
                DisruptionEvent.source == payload.source,
                DisruptionEvent.external_event_id == payload.external_event_id,
            )
        )
        existing = existing_res.scalar_one_or_none()
        if existing is not None:
            return existing, False

    node, company = await resolve_entities(
        session,
        logistics_node_name=payload.logistics_node_name,
        hub_code=payload.hub_code,
        company_name=payload.company_name,
        ticker=payload.ticker,
        free_text=payload.summary,
    )

    event = DisruptionEvent(
        logistics_node_id=node.id if node else None,
        affected_company_id=company.id if company else None,
        severity=severity,
        event_type=payload.event_type,
        summary=payload.summary,
        source=payload.source,
        external_event_id=payload.external_event_id,
        is_active=True,
        raw_payload=payload.raw_payload or payload.metrics or None,
        detected_at=payload.detected_at,
    )
    session.add(event)
    await session.flush()
    return event, True


async def run_ingestion(
    session: AsyncSession,
    connectors: list[BaseConnector] | None = None,
    settings: Settings | None = None,
    connector_names: list[str] | None = None,
) -> list[IngestionRun]:
    """Execute connectors, normalize anomalies, and record IngestionRun entries."""
    cfg = settings or get_settings()
    active_connectors = (
        connectors
        if connectors is not None
        else build_default_connectors(settings=cfg, connector_names=connector_names)
    )
    runs: list[IngestionRun] = []

    for connector in active_connectors:
        run = IngestionRun(
            source_name=connector.source_name,
            connector_name=connector.connector_name,
            status="running",
            records_fetched=0,
            disruptions_ingested=0,
            started_at=datetime.now(timezone.utc),
        )
        session.add(run)
        await session.flush()

        try:
            events = await connector.fetch_events()
            run.records_fetched = len(events)
            ingested = 0
            for item in events:
                severity = classify_anomaly_severity(item, cfg)
                if severity is None:
                    continue
                event, created = await persist_disruption(
                    session,
                    payload=item,
                    severity=severity,
                )
                if created:
                    ingested += 1
                    if cfg.alert_webhook_url:
                        node_name = None
                        company_name = None
                        if event.logistics_node_id is not None:
                            node_res = await session.execute(
                                select(LogisticsNode.name).where(
                                    LogisticsNode.id == event.logistics_node_id
                                )
                            )
                            node_name = node_res.scalar_one_or_none()
                        if event.affected_company_id is not None:
                            comp_res = await session.execute(
                                select(Company.name).where(
                                    Company.id == event.affected_company_id
                                )
                            )
                            company_name = comp_res.scalar_one_or_none()
                        await send_alert_notification(
                            event,
                            settings=cfg,
                            node_name=node_name,
                            company_name=company_name,
                        )
            run.disruptions_ingested = ingested
            run.status = "success"
        except Exception as exc:  # pragma: no cover - verified in error handling path
            run.status = "failed"
            run.error_message = str(exc)
        finally:
            run.finished_at = datetime.now(timezone.utc)
            await session.commit()
            await session.refresh(run)
            runs.append(run)

    return runs


async def _cli_main(
    dry_run: bool = False,
    connector_names: list[str] | None = None,
) -> None:
    cfg = get_settings()
    if dry_run:
        connectors = build_default_connectors(settings=cfg, connector_names=connector_names)
        for connector in connectors:
            events = await connector.fetch_events()
            anomalies = [
                (
                    ev.external_event_id,
                    ev.logistics_node_name or ev.ticker or ev.company_name,
                    classify_anomaly_severity(ev, cfg),
                )
                for ev in events
                if classify_anomaly_severity(ev, cfg) is not None
            ]
            print(
                f"[dry-run] connector={connector.connector_name} "
                f"fetched={len(events)} anomalies={len(anomalies)} details={anomalies}"
            )
        return

    from app.services.ingestion_mock import seed_mock_data

    await init_db()
    try:
        session_factory = get_session_factory()
        async with session_factory() as session:
            await seed_mock_data(session, only_if_empty=True)
            runs = await run_ingestion(session, settings=cfg, connector_names=connector_names)
            for run in runs:
                print(
                    f"run_id={run.id} source={run.source_name} status={run.status} "
                    f"fetched={run.records_fetched} ingested={run.disruptions_ingested}"
                )
    finally:
        await dispose_engine()


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run registered supply chain ingestion connectors on demand."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch and classify anomalies without writing to the database.",
    )
    parser.add_argument(
        "--connector",
        action="append",
        dest="connectors",
        default=None,
        metavar="NAME",
        help="Connector key to run (repeatable). Overrides ENABLED_CONNECTORS.",
    )
    parser.add_argument(
        "--list-connectors",
        action="store_true",
        help="Print registered connector keys and exit without running ingestion.",
    )
    return parser


def main() -> None:
    parser = build_arg_parser()
    args = parser.parse_args()

    if args.list_connectors:
        cfg = get_settings()
        enabled = {part.strip() for part in cfg.enabled_connectors.split(",") if part.strip()}
        for key, connector_cls in CONNECTOR_REGISTRY.items():
            status_label = " [enabled]" if key in enabled else ""
            print(f"{key} ({connector_cls.connector_name}){status_label}")
        return

    try:
        asyncio.run(_cli_main(dry_run=args.dry_run, connector_names=args.connectors))
    except ValueError as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
