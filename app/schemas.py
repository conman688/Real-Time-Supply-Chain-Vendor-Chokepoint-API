"""Pydantic v2 API response/request models and connector payload contract."""

from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_serializer, field_validator

SeverityLevel = Literal["low", "medium", "high", "critical"]

SEVERITY_RANK: dict[str, int] = {
    "low": 1,
    "medium": 2,
    "high": 3,
    "critical": 4,
}


def _ensure_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _format_utc_z(value: datetime) -> str:
    return _ensure_utc(value).strftime("%Y-%m-%dT%H:%M:%SZ")


class DependencyLocation(BaseModel):
    country: str = Field(min_length=2, max_length=2)
    port_or_hub: str | None = None


class ActiveAlert(BaseModel):
    severity: SeverityLevel
    event_type: str
    summary: str
    source: str
    detected_at: datetime

    @field_validator("detected_at", mode="after")
    @classmethod
    def _normalize_dt(cls, v: datetime) -> datetime:
        return _ensure_utc(v)

    @field_serializer("detected_at")
    def _serialize_dt(self, v: datetime) -> str:
        return _format_utc_z(v)


class DependencyExposure(BaseModel):
    entity_name: str
    entity_type: str
    tier: int = Field(ge=1)
    dependency_category: str
    estimated_revenue_impact_pct: float = Field(ge=0.0, le=100.0)
    location: DependencyLocation
    active_alert: ActiveAlert | None = None


class ExposureResponse(BaseModel):
    """Exact response contract for GET /v1/exposure/{ticker}."""

    ticker: str
    company_name: str
    overall_chokepoint_risk: float = Field(ge=0.0, le=1.0)
    active_disruptions_count: int = Field(ge=0)
    dependencies: list[DependencyExposure]


class AlertFeedItem(BaseModel):
    id: int
    severity: SeverityLevel
    event_type: str
    summary: str
    source: str
    detected_at: datetime
    logistics_node: str | None = None
    country: str | None = None
    affected_entity: str | None = None
    affected_tickers: list[str] = Field(default_factory=list)
    sectors: list[str] = Field(default_factory=list)

    @field_validator("detected_at", mode="after")
    @classmethod
    def _normalize_dt(cls, v: datetime) -> datetime:
        return _ensure_utc(v)

    @field_serializer("detected_at")
    def _serialize_dt(self, v: datetime) -> str:
        return _format_utc_z(v)


class AlertsFeedResponse(BaseModel):
    count: int
    alerts: list[AlertFeedItem]


class RawDisruptionPayload(BaseModel):
    """Normalized payload emitted by all BaseConnector implementations."""

    model_config = ConfigDict(extra="ignore")

    source: str = Field(min_length=1, max_length=120)
    event_type: str = Field(min_length=1, max_length=80)
    summary: str = Field(min_length=1)
    severity: SeverityLevel | None = None
    external_event_id: str | None = Field(default=None, max_length=160)
    logistics_node_name: str | None = None
    hub_code: str | None = None
    company_name: str | None = None
    ticker: str | None = None
    country: str | None = Field(default=None, min_length=2, max_length=2)
    detected_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    metrics: dict[str, Any] = Field(default_factory=dict)
    raw_payload: dict[str, Any] | None = None

    @field_validator("detected_at", mode="after")
    @classmethod
    def _normalize_dt(cls, v: datetime) -> datetime:
        return _ensure_utc(v)


class WebhookIngestRequest(BaseModel):
    """Accepts either structured connector payloads or raw unstructured events."""

    model_config = ConfigDict(extra="ignore")

    source: str = Field(default="external_webhook", min_length=1, max_length=120)
    event_type: str | None = Field(default=None, max_length=80)
    severity: SeverityLevel | None = None
    summary: str | None = None
    text: str | None = None
    external_event_id: str | None = Field(default=None, max_length=160)
    logistics_node_name: str | None = None
    hub_code: str | None = None
    company_name: str | None = None
    ticker: str | None = None
    country: str | None = Field(default=None, min_length=2, max_length=2)
    detected_at: datetime | None = None
    metrics: dict[str, Any] = Field(default_factory=dict)
    raw_payload: dict[str, Any] | None = None


class WebhookIngestResponse(BaseModel):
    status: Literal["ingested", "duplicate"]
    disruption_id: int
    severity: SeverityLevel
    event_type: str
    summary: str
    source: str
    matched_node: str | None = None
    matched_company: str | None = None
    detected_at: datetime

    @field_validator("detected_at", mode="after")
    @classmethod
    def _normalize_dt(cls, v: datetime) -> datetime:
        return _ensure_utc(v)

    @field_serializer("detected_at")
    def _serialize_dt(self, v: datetime) -> str:
        return _format_utc_z(v)


class IngestionRunRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    source_name: str
    connector_name: str
    status: str
    records_fetched: int
    disruptions_ingested: int
    error_message: str | None = None
    started_at: datetime
    finished_at: datetime | None = None

    @field_validator("started_at", mode="after")
    @classmethod
    def _normalize_started(cls, v: datetime) -> datetime:
        return _ensure_utc(v)

    @field_validator("finished_at", mode="after")
    @classmethod
    def _normalize_finished(cls, v: datetime | None) -> datetime | None:
        return _ensure_utc(v) if v is not None else None

    @field_serializer("started_at")
    def _serialize_started(self, v: datetime) -> str:
        return _format_utc_z(v)

    @field_serializer("finished_at")
    def _serialize_finished(self, v: datetime | None) -> str | None:
        return _format_utc_z(v) if v is not None else None


class IngestionRunsResponse(BaseModel):
    count: int
    runs: list[IngestionRunRead]


class CompanyRead(BaseModel):
    id: int
    ticker: str | None = None
    name: str
    entity_type: str
    sector: str | None = None
    country: str
    primary_node: str | None = None


class CompaniesResponse(BaseModel):
    count: int
    companies: list[CompanyRead]


class LogisticsNodeRead(BaseModel):
    id: int
    name: str
    node_type: str
    country: str
    hub_code: str | None = None
    region: str | None = None
    active_disruptions_count: int
    linked_companies_count: int


class NodesResponse(BaseModel):
    count: int
    nodes: list[LogisticsNodeRead]


class SchedulerStatus(BaseModel):
    enabled: bool
    running: bool
    interval_seconds: float
    cycles_completed: int
    last_error: str | None = None
    last_run_at: datetime | None = None

    @field_validator("last_run_at", mode="after")
    @classmethod
    def _normalize_last_run(cls, v: datetime | None) -> datetime | None:
        return _ensure_utc(v) if v is not None else None

    @field_serializer("last_run_at")
    def _serialize_last_run(self, v: datetime | None) -> str | None:
        return _format_utc_z(v) if v is not None else None


class HealthResponse(BaseModel):
    status: Literal["ok", "degraded"]
    database: Literal["ok", "error"]
    live_ingestion_enabled: bool
    scheduler: SchedulerStatus


class ShockSimulationRequest(BaseModel):
    """Counterfactual 'what-if' disruption request (read-only; never persists)."""

    node_names: list[str] = Field(default_factory=list)
    hub_codes: list[str] = Field(default_factory=list)
    company_names: list[str] = Field(default_factory=list)
    tickers: list[str] = Field(default_factory=list)
    severity: SeverityLevel = "high"
    event_type: str = Field(default="simulated_outage", min_length=1, max_length=80)
    sector: str | None = None


class SimulatedDependencyHit(BaseModel):
    entity_name: str
    tier: int = Field(ge=1)
    dependency_category: str
    estimated_revenue_impact_pct: float = Field(ge=0.0, le=100.0)
    port_or_hub: str | None = None


class SimulatedTickerImpact(BaseModel):
    ticker: str
    company_name: str
    sector: str | None = None
    baseline_risk: float = Field(ge=0.0, le=1.0)
    simulated_risk: float = Field(ge=0.0, le=1.0)
    risk_delta: float = Field(ge=0.0, le=1.0)
    baseline_active_disruptions: int = Field(ge=0)
    simulated_active_disruptions: int = Field(ge=0)
    exposed_revenue_impact_pct: float = Field(ge=0.0, le=100.0)
    impacted_dependencies: list[SimulatedDependencyHit] = Field(default_factory=list)


class ShockSimulationResponse(BaseModel):
    """Ranked before/after blast-radius estimate for a hypothetical shock."""

    severity: SeverityLevel
    event_type: str
    resolved_nodes: list[str]
    resolved_companies: list[str]
    unresolved_targets: list[str]
    affected_tickers_count: int
    impacts: list[SimulatedTickerImpact]
