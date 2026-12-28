"""SQLAlchemy 2.0 ORM models for the supply chain dependency graph."""

from datetime import datetime, timezone
from typing import Any

from sqlalchemy import (
    JSON,
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database import Base


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class LogisticsNode(Base):
    """Physical chokepoint node such as a shipping port, fab cluster, or power hub."""

    __tablename__ = "logistics_nodes"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(200), unique=True, index=True, nullable=False)
    node_type: Mapped[str] = mapped_column(String(64), nullable=False)
    country: Mapped[str] = mapped_column(String(2), nullable=False)
    hub_code: Mapped[str | None] = mapped_column(String(32), index=True, nullable=True)
    region: Mapped[str | None] = mapped_column(String(120), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utcnow, nullable=False)

    companies: Mapped[list["Company"]] = relationship(back_populates="primary_node")
    disruptions: Mapped[list["DisruptionEvent"]] = relationship(back_populates="logistics_node")


class Company(Base):
    """Public equity issuer or private supplier entity in the dependency graph."""

    __tablename__ = "companies"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    ticker: Mapped[str | None] = mapped_column(String(16), unique=True, index=True, nullable=True)
    name: Mapped[str] = mapped_column(String(255), unique=True, index=True, nullable=False)
    entity_type: Mapped[str] = mapped_column(String(64), nullable=False, default="private_supplier")
    sector: Mapped[str | None] = mapped_column(String(120), index=True, nullable=True)
    country: Mapped[str] = mapped_column(String(2), nullable=False)
    primary_node_id: Mapped[int | None] = mapped_column(
        ForeignKey("logistics_nodes.id", ondelete="SET NULL"),
        nullable=True,
    )
    metadata_json: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utcnow, nullable=False)

    primary_node: Mapped[LogisticsNode | None] = relationship(back_populates="companies")
    upstream_relationships: Mapped[list["SupplierRelationship"]] = relationship(
        foreign_keys="SupplierRelationship.customer_id",
        back_populates="customer",
        cascade="all, delete-orphan",
    )
    downstream_relationships: Mapped[list["SupplierRelationship"]] = relationship(
        foreign_keys="SupplierRelationship.supplier_id",
        back_populates="supplier",
        cascade="all, delete-orphan",
    )
    disruptions: Mapped[list["DisruptionEvent"]] = relationship(back_populates="affected_company")


class SupplierRelationship(Base):
    """Directed edge linking a customer company to an upstream supplier."""

    __tablename__ = "supplier_relationships"
    __table_args__ = (
        UniqueConstraint(
            "customer_id",
            "supplier_id",
            "dependency_category",
            name="uq_customer_supplier_category",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    customer_id: Mapped[int] = mapped_column(
        ForeignKey("companies.id", ondelete="CASCADE"),
        index=True,
        nullable=False,
    )
    supplier_id: Mapped[int] = mapped_column(
        ForeignKey("companies.id", ondelete="CASCADE"),
        index=True,
        nullable=False,
    )
    dependency_category: Mapped[str] = mapped_column(String(120), nullable=False)
    estimated_revenue_impact_pct: Mapped[float] = mapped_column(Float, nullable=False)
    criticality_weight: Mapped[float] = mapped_column(Float, nullable=False, default=1.0)
    logistics_node_id: Mapped[int | None] = mapped_column(
        ForeignKey("logistics_nodes.id", ondelete="SET NULL"),
        nullable=True,
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utcnow, nullable=False)

    customer: Mapped[Company] = relationship(
        foreign_keys=[customer_id],
        back_populates="upstream_relationships",
    )
    supplier: Mapped[Company] = relationship(
        foreign_keys=[supplier_id],
        back_populates="downstream_relationships",
    )
    logistics_node: Mapped[LogisticsNode | None] = relationship()


class DisruptionEvent(Base):
    """Observed disruption affecting a logistics node and/or company."""

    __tablename__ = "disruption_events"
    __table_args__ = (
        UniqueConstraint("source", "external_event_id", name="uq_disruption_source_external_id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    logistics_node_id: Mapped[int | None] = mapped_column(
        ForeignKey("logistics_nodes.id", ondelete="SET NULL"),
        index=True,
        nullable=True,
    )
    affected_company_id: Mapped[int | None] = mapped_column(
        ForeignKey("companies.id", ondelete="SET NULL"),
        index=True,
        nullable=True,
    )
    severity: Mapped[str] = mapped_column(String(16), index=True, nullable=False)
    event_type: Mapped[str] = mapped_column(String(80), index=True, nullable=False)
    summary: Mapped[str] = mapped_column(Text, nullable=False)
    source: Mapped[str] = mapped_column(String(120), index=True, nullable=False)
    external_event_id: Mapped[str | None] = mapped_column(String(160), nullable=True)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, index=True, nullable=False)
    raw_payload: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    detected_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utcnow, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utcnow, nullable=False)

    logistics_node: Mapped[LogisticsNode | None] = relationship(back_populates="disruptions")
    affected_company: Mapped[Company | None] = relationship(back_populates="disruptions")


class IngestionRun(Base):
    """Audit trail for connector executions and data freshness monitoring."""

    __tablename__ = "ingestion_runs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    source_name: Mapped[str] = mapped_column(String(120), index=True, nullable=False)
    connector_name: Mapped[str] = mapped_column(String(160), nullable=False)
    status: Mapped[str] = mapped_column(String(32), index=True, nullable=False, default="running")
    records_fetched: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    disruptions_ingested: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utcnow, nullable=False)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
