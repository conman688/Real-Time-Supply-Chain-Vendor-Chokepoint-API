"""FastAPI entrypoint for the Real-Time Supply Chain & Vendor Chokepoint API."""

import hmac
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Annotated

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Response, status
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.config import Settings, get_settings
from app.database import dispose_engine, get_db, get_session_factory, init_db
from app.models import Company, DisruptionEvent, IngestionRun, LogisticsNode
from app.schemas import (
    AlertsFeedResponse,
    CompaniesResponse,
    CompanyRead,
    ExposureResponse,
    HealthResponse,
    IngestionRunRead,
    IngestionRunsResponse,
    LogisticsNodeRead,
    NodesResponse,
    RawDisruptionPayload,
    SchedulerStatus,
    SeverityLevel,
    ShockSimulationRequest,
    ShockSimulationResponse,
    WebhookIngestRequest,
    WebhookIngestResponse,
)
from app.services.graph_resolver import get_alerts_feed, resolve_ticker_exposure
from app.services.ingestion_mock import seed_mock_data
from app.services.live_ingestor import (
    classify_anomaly_severity,
    infer_event_type_and_severity,
    persist_disruption,
)
from app.services.scheduler import IngestionScheduler
from app.services.shock_simulator import simulate_shock


def verify_api_key(
    x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
    settings: Settings = Depends(get_settings),
) -> str:
    """Validate the X-API-Key request header using constant-time comparison."""
    if not x_api_key or not hmac.compare_digest(x_api_key, settings.api_key):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing X-API-Key header.",
        )
    return x_api_key


@asynccontextmanager
async def lifespan(application: FastAPI):
    settings = get_settings()
    await init_db()
    if settings.auto_seed_mock_data:
        session_factory = get_session_factory()
        async with session_factory() as session:
            await seed_mock_data(session, only_if_empty=True)
            if settings.seed_extended_watchlist:
                from app.services.watchlist_catalog import seed_extended_watchlist

                await seed_extended_watchlist(session)
    scheduler = IngestionScheduler(settings=settings)
    application.state.scheduler = scheduler
    scheduler.start()
    try:
        yield
    finally:
        await scheduler.stop()
        await dispose_engine()


def create_app() -> FastAPI:
    settings = get_settings()
    application = FastAPI(
        title=settings.app_name,
        version=settings.app_version,
        description=(
            "Headless JSON API mapping public equity tickers to multi-tier private suppliers, "
            "logistics chokepoints, and real-time operational disruptions."
        ),
        lifespan=lifespan,
    )
    application.state.scheduler = IngestionScheduler(settings=settings)

    @application.get(
        "/health",
        response_model=HealthResponse,
        summary="Unauthenticated readiness probe for database and scheduler status",
    )
    async def health_check(
        response: Response,
        session: AsyncSession = Depends(get_db),
        cfg: Settings = Depends(get_settings),
    ) -> HealthResponse:
        db_ok = True
        try:
            await session.execute(text("SELECT 1"))
        except Exception:
            db_ok = False
            response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE

        sched: IngestionScheduler | None = getattr(application.state, "scheduler", None)
        sched_status = (
            sched.status()
            if sched is not None
            else SchedulerStatus(
                enabled=cfg.live_ingestion_enabled,
                running=False,
                interval_seconds=cfg.ingestion_poll_interval_seconds,
                cycles_completed=0,
            )
        )
        return HealthResponse(
            status="ok" if db_ok else "degraded",
            database="ok" if db_ok else "error",
            live_ingestion_enabled=cfg.live_ingestion_enabled,
            scheduler=sched_status,
        )

    @application.get(
        "/v1/exposure/{ticker}",
        response_model=ExposureResponse,
        summary="Get multi-tier supply chain exposure for a public ticker",
        dependencies=[Depends(verify_api_key)],
    )
    async def get_exposure(
        ticker: str,
        session: AsyncSession = Depends(get_db),
    ) -> ExposureResponse:
        exposure = await resolve_ticker_exposure(session, ticker)
        if exposure is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Ticker '{ticker.upper()}' not found.",
            )
        return exposure

    @application.get(
        "/v1/alerts/feed",
        response_model=AlertsFeedResponse,
        summary="List active supply chain disruption alerts across tracked tickers",
        dependencies=[Depends(verify_api_key)],
    )
    async def list_alerts_feed(
        min_severity: Annotated[
            SeverityLevel | None,
            Query(description="Minimum severity threshold (low, medium, high, critical)."),
        ] = None,
        sector: Annotated[
            str | None,
            Query(description="Filter alerts affecting tickers in the given sector."),
        ] = None,
        session: AsyncSession = Depends(get_db),
    ) -> AlertsFeedResponse:
        return await get_alerts_feed(session, min_severity=min_severity, sector=sector)

    @application.post(
        "/v1/ingest/webhook",
        response_model=WebhookIngestResponse,
        status_code=status.HTTP_201_CREATED,
        summary="Ingest raw unstructured or connector-normalized disruption events",
        dependencies=[Depends(verify_api_key)],
    )
    async def ingest_webhook(
        body: WebhookIngestRequest,
        session: AsyncSession = Depends(get_db),
        cfg: Settings = Depends(get_settings),
    ) -> WebhookIngestResponse:
        summary = (body.summary or body.text or "").strip()
        if not summary:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="Either 'summary' or 'text' must be provided.",
            )

        inferred_type, inferred_severity = infer_event_type_and_severity(body)
        payload = RawDisruptionPayload(
            source=body.source,
            event_type=inferred_type,
            summary=summary,
            severity=body.severity,
            external_event_id=body.external_event_id,
            logistics_node_name=body.logistics_node_name,
            hub_code=body.hub_code,
            company_name=body.company_name,
            ticker=body.ticker,
            country=body.country,
            detected_at=body.detected_at or datetime.now(timezone.utc),
            metrics=body.metrics,
            raw_payload=body.raw_payload or body.model_dump(mode="json", exclude_none=True),
        )

        # Prefer metric-based classification when telemetry metrics are supplied.
        if payload.metrics:
            metric_severity = classify_anomaly_severity(payload, cfg)
            resolved_severity = metric_severity or inferred_severity
        else:
            resolved_severity = body.severity or inferred_severity

        event, created = await persist_disruption(
            session,
            payload=payload,
            severity=resolved_severity,
        )
        await session.commit()
        await session.refresh(event)

        matched_node_name: str | None = None
        if event.logistics_node_id is not None:
            node_res = await session.execute(
                select(LogisticsNode.name).where(LogisticsNode.id == event.logistics_node_id)
            )
            matched_node_name = node_res.scalar_one_or_none()

        matched_company_name: str | None = None
        if event.affected_company_id is not None:
            comp_res = await session.execute(
                select(Company.name).where(Company.id == event.affected_company_id)
            )
            matched_company_name = comp_res.scalar_one_or_none()

        return WebhookIngestResponse(
            status="ingested" if created else "duplicate",
            disruption_id=event.id,
            severity=event.severity,  # type: ignore[arg-type]
            event_type=event.event_type,
            summary=event.summary,
            source=event.source,
            matched_node=matched_node_name,
            matched_company=matched_company_name,
            detected_at=event.detected_at,
        )

    @application.get(
        "/v1/ingestion/runs",
        response_model=IngestionRunsResponse,
        summary="List recent connector ingestion runs for observability",
        dependencies=[Depends(verify_api_key)],
    )
    async def list_ingestion_runs(
        source_name: Annotated[
            str | None,
            Query(description="Filter runs by connector source name."),
        ] = None,
        limit: Annotated[int, Query(ge=1, le=200)] = 50,
        session: AsyncSession = Depends(get_db),
    ) -> IngestionRunsResponse:
        stmt = select(IngestionRun).order_by(IngestionRun.started_at.desc(), IngestionRun.id.desc())
        if source_name:
            stmt = stmt.where(IngestionRun.source_name == source_name.strip())
        stmt = stmt.limit(limit)

        rows = (await session.execute(stmt)).scalars().all()
        runs = [IngestionRunRead.model_validate(row) for row in rows]
        return IngestionRunsResponse(count=len(runs), runs=runs)

    @application.get(
        "/v1/companies",
        response_model=CompaniesResponse,
        summary="List tracked public companies and private suppliers",
        dependencies=[Depends(verify_api_key)],
    )
    async def list_companies(
        entity_type: Annotated[
            str | None,
            Query(description="Filter by entity type (e.g., public_company, private_supplier)."),
        ] = None,
        sector: Annotated[
            str | None,
            Query(description="Filter by industry sector."),
        ] = None,
        has_ticker: Annotated[
            bool | None,
            Query(description="Filter for entities with (true) or without (false) a public ticker."),
        ] = None,
        session: AsyncSession = Depends(get_db),
    ) -> CompaniesResponse:
        stmt = (
            select(Company)
            .options(selectinload(Company.primary_node))
            .order_by(Company.id.asc())
        )
        if entity_type and entity_type.strip():
            stmt = stmt.where(func.lower(Company.entity_type) == entity_type.strip().lower())
        if sector and sector.strip():
            stmt = stmt.where(func.lower(Company.sector) == sector.strip().lower())
        if has_ticker is True:
            stmt = stmt.where(Company.ticker.is_not(None))
        elif has_ticker is False:
            stmt = stmt.where(Company.ticker.is_(None))

        rows = (await session.execute(stmt)).scalars().all()
        companies = [
            CompanyRead(
                id=company.id,
                ticker=company.ticker,
                name=company.name,
                entity_type=company.entity_type,
                sector=company.sector,
                country=company.country,
                primary_node=company.primary_node.name if company.primary_node else None,
            )
            for company in rows
        ]
        return CompaniesResponse(count=len(companies), companies=companies)

    @application.get(
        "/v1/nodes",
        response_model=NodesResponse,
        summary="List tracked logistics chokepoint nodes with active disruption and company counts",
        dependencies=[Depends(verify_api_key)],
    )
    async def list_nodes(
        node_type: Annotated[
            str | None,
            Query(description="Filter by node type (e.g., port, fab_cluster, power_grid)."),
        ] = None,
        country: Annotated[
            str | None,
            Query(description="Filter by two-letter ISO country code."),
        ] = None,
        session: AsyncSession = Depends(get_db),
    ) -> NodesResponse:
        active_disruptions_subq = (
            select(
                DisruptionEvent.logistics_node_id.label("node_id"),
                func.count(DisruptionEvent.id).label("active_disruptions_count"),
            )
            .where(
                DisruptionEvent.logistics_node_id.is_not(None),
                DisruptionEvent.is_active.is_(True),
            )
            .group_by(DisruptionEvent.logistics_node_id)
            .subquery()
        )
        linked_companies_subq = (
            select(
                Company.primary_node_id.label("node_id"),
                func.count(Company.id).label("linked_companies_count"),
            )
            .where(Company.primary_node_id.is_not(None))
            .group_by(Company.primary_node_id)
            .subquery()
        )

        stmt = (
            select(
                LogisticsNode,
                func.coalesce(active_disruptions_subq.c.active_disruptions_count, 0).label(
                    "active_disruptions_count"
                ),
                func.coalesce(linked_companies_subq.c.linked_companies_count, 0).label(
                    "linked_companies_count"
                ),
            )
            .outerjoin(
                active_disruptions_subq,
                LogisticsNode.id == active_disruptions_subq.c.node_id,
            )
            .outerjoin(
                linked_companies_subq,
                LogisticsNode.id == linked_companies_subq.c.node_id,
            )
            .order_by(LogisticsNode.id.asc())
        )
        if node_type and node_type.strip():
            stmt = stmt.where(func.lower(LogisticsNode.node_type) == node_type.strip().lower())
        if country and country.strip():
            stmt = stmt.where(func.upper(LogisticsNode.country) == country.strip().upper())

        rows = (await session.execute(stmt)).all()
        nodes = [
            LogisticsNodeRead(
                id=node.id,
                name=node.name,
                node_type=node.node_type,
                country=node.country,
                hub_code=node.hub_code,
                region=node.region,
                active_disruptions_count=int(active_count),
                linked_companies_count=int(linked_count),
            )
            for node, active_count, linked_count in rows
        ]
        return NodesResponse(count=len(nodes), nodes=nodes)

    @application.post(
        "/v1/simulate/shock",
        response_model=ShockSimulationResponse,
        summary="Simulate a hypothetical node or supplier disruption (read-only)",
        dependencies=[Depends(verify_api_key)],
    )
    async def run_shock_simulation(
        body: ShockSimulationRequest,
        session: AsyncSession = Depends(get_db),
    ) -> ShockSimulationResponse:
        has_any_target = any(
            [
                any(x.strip() for x in body.node_names),
                any(x.strip() for x in body.hub_codes),
                any(x.strip() for x in body.company_names),
                any(x.strip() for x in body.tickers),
            ]
        )
        if not has_any_target:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="Provide at least one target in node_names, hub_codes, company_names, or tickers.",
            )

        result = await simulate_shock(session, body)
        if not result.resolved_nodes and not result.resolved_companies:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"No matching nodes or companies found for targets: {result.unresolved_targets}",
            )
        return result

    return application


app = create_app()
