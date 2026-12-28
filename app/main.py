"""FastAPI entrypoint for the Real-Time Supply Chain & Vendor Chokepoint API."""

import hmac
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Annotated

from fastapi import Depends, FastAPI, Header, HTTPException, Query, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import Settings, get_settings
from app.database import dispose_engine, get_db, get_session_factory, init_db
from app.models import Company, IngestionRun, LogisticsNode
from app.schemas import (
    AlertsFeedResponse,
    ExposureResponse,
    IngestionRunRead,
    IngestionRunsResponse,
    RawDisruptionPayload,
    SeverityLevel,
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
async def lifespan(_app: FastAPI):
    settings = get_settings()
    await init_db()
    if settings.auto_seed_mock_data:
        session_factory = get_session_factory()
        async with session_factory() as session:
            await seed_mock_data(session, only_if_empty=True)
    yield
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

    return application


app = create_app()
