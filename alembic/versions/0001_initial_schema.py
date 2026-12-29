"""Initial supply chain chokepoint schema.

Revision ID: 0001_initial_schema
Revises:
Create Date: 2026-12-29
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "0001_initial_schema"
down_revision: Union[str, Sequence[str], None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "logistics_nodes",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("name", sa.String(length=200), nullable=False),
        sa.Column("node_type", sa.String(length=64), nullable=False),
        sa.Column("country", sa.String(length=2), nullable=False),
        sa.Column("hub_code", sa.String(length=32), nullable=True),
        sa.Column("region", sa.String(length=120), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("name"),
    )
    op.create_index("ix_logistics_nodes_hub_code", "logistics_nodes", ["hub_code"], unique=False)
    op.create_index("ix_logistics_nodes_name", "logistics_nodes", ["name"], unique=True)

    op.create_table(
        "companies",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("ticker", sa.String(length=16), nullable=True),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("entity_type", sa.String(length=64), nullable=False),
        sa.Column("sector", sa.String(length=120), nullable=True),
        sa.Column("country", sa.String(length=2), nullable=False),
        sa.Column("primary_node_id", sa.Integer(), nullable=True),
        sa.Column("metadata_json", sa.JSON(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["primary_node_id"], ["logistics_nodes.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("name"),
        sa.UniqueConstraint("ticker"),
    )
    op.create_index("ix_companies_name", "companies", ["name"], unique=True)
    op.create_index("ix_companies_sector", "companies", ["sector"], unique=False)
    op.create_index("ix_companies_ticker", "companies", ["ticker"], unique=True)

    op.create_table(
        "supplier_relationships",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("customer_id", sa.Integer(), nullable=False),
        sa.Column("supplier_id", sa.Integer(), nullable=False),
        sa.Column("dependency_category", sa.String(length=120), nullable=False),
        sa.Column("estimated_revenue_impact_pct", sa.Float(), nullable=False),
        sa.Column("criticality_weight", sa.Float(), nullable=False),
        sa.Column("logistics_node_id", sa.Integer(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["customer_id"], ["companies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["logistics_node_id"], ["logistics_nodes.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["supplier_id"], ["companies.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "customer_id",
            "supplier_id",
            "dependency_category",
            name="uq_customer_supplier_category",
        ),
    )
    op.create_index(
        "ix_supplier_relationships_customer_id",
        "supplier_relationships",
        ["customer_id"],
        unique=False,
    )
    op.create_index(
        "ix_supplier_relationships_supplier_id",
        "supplier_relationships",
        ["supplier_id"],
        unique=False,
    )

    op.create_table(
        "disruption_events",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("logistics_node_id", sa.Integer(), nullable=True),
        sa.Column("affected_company_id", sa.Integer(), nullable=True),
        sa.Column("severity", sa.String(length=16), nullable=False),
        sa.Column("event_type", sa.String(length=80), nullable=False),
        sa.Column("summary", sa.Text(), nullable=False),
        sa.Column("source", sa.String(length=120), nullable=False),
        sa.Column("external_event_id", sa.String(length=160), nullable=True),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column("raw_payload", sa.JSON(), nullable=True),
        sa.Column("detected_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["affected_company_id"], ["companies.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["logistics_node_id"], ["logistics_nodes.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "source",
            "external_event_id",
            name="uq_disruption_source_external_id",
        ),
    )
    op.create_index(
        "ix_disruption_events_affected_company_id",
        "disruption_events",
        ["affected_company_id"],
        unique=False,
    )
    op.create_index(
        "ix_disruption_events_event_type",
        "disruption_events",
        ["event_type"],
        unique=False,
    )
    op.create_index(
        "ix_disruption_events_is_active",
        "disruption_events",
        ["is_active"],
        unique=False,
    )
    op.create_index(
        "ix_disruption_events_logistics_node_id",
        "disruption_events",
        ["logistics_node_id"],
        unique=False,
    )
    op.create_index("ix_disruption_events_severity", "disruption_events", ["severity"], unique=False)
    op.create_index("ix_disruption_events_source", "disruption_events", ["source"], unique=False)

    op.create_table(
        "ingestion_runs",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("source_name", sa.String(length=120), nullable=False),
        sa.Column("connector_name", sa.String(length=160), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("records_fetched", sa.Integer(), nullable=False),
        sa.Column("disruptions_ingested", sa.Integer(), nullable=False),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_ingestion_runs_source_name", "ingestion_runs", ["source_name"], unique=False)
    op.create_index("ix_ingestion_runs_status", "ingestion_runs", ["status"], unique=False)


def downgrade() -> None:
    op.drop_index("ix_ingestion_runs_status", table_name="ingestion_runs")
    op.drop_index("ix_ingestion_runs_source_name", table_name="ingestion_runs")
    op.drop_table("ingestion_runs")

    op.drop_index("ix_disruption_events_source", table_name="disruption_events")
    op.drop_index("ix_disruption_events_severity", table_name="disruption_events")
    op.drop_index("ix_disruption_events_logistics_node_id", table_name="disruption_events")
    op.drop_index("ix_disruption_events_is_active", table_name="disruption_events")
    op.drop_index("ix_disruption_events_event_type", table_name="disruption_events")
    op.drop_index("ix_disruption_events_affected_company_id", table_name="disruption_events")
    op.drop_table("disruption_events")

    op.drop_index("ix_supplier_relationships_supplier_id", table_name="supplier_relationships")
    op.drop_index("ix_supplier_relationships_customer_id", table_name="supplier_relationships")
    op.drop_table("supplier_relationships")

    op.drop_index("ix_companies_ticker", table_name="companies")
    op.drop_index("ix_companies_sector", table_name="companies")
    op.drop_index("ix_companies_name", table_name="companies")
    op.drop_table("companies")

    op.drop_index("ix_logistics_nodes_name", table_name="logistics_nodes")
    op.drop_index("ix_logistics_nodes_hub_code", table_name="logistics_nodes")
    op.drop_table("logistics_nodes")
