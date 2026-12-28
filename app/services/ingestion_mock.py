"""Idempotent mock data seeder for NVDA, AAPL, and TSLA supply chains."""

from datetime import datetime, timezone

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Company, DisruptionEvent, LogisticsNode, SupplierRelationship


async def _get_or_create_node(
    session: AsyncSession,
    *,
    name: str,
    node_type: str,
    country: str,
    hub_code: str | None = None,
    region: str | None = None,
) -> LogisticsNode:
    result = await session.execute(select(LogisticsNode).where(LogisticsNode.name == name))
    node = result.scalar_one_or_none()
    if node is None:
        node = LogisticsNode(
            name=name,
            node_type=node_type,
            country=country,
            hub_code=hub_code,
            region=region,
        )
        session.add(node)
        await session.flush()
    return node


async def _get_or_create_company(
    session: AsyncSession,
    *,
    name: str,
    entity_type: str,
    country: str,
    ticker: str | None = None,
    sector: str | None = None,
    primary_node_id: int | None = None,
) -> Company:
    result = await session.execute(select(Company).where(Company.name == name))
    company = result.scalar_one_or_none()
    if company is None:
        company = Company(
            name=name,
            ticker=ticker,
            entity_type=entity_type,
            sector=sector,
            country=country,
            primary_node_id=primary_node_id,
        )
        session.add(company)
        await session.flush()
    return company


async def _get_or_create_relationship(
    session: AsyncSession,
    *,
    customer_id: int,
    supplier_id: int,
    dependency_category: str,
    estimated_revenue_impact_pct: float,
    criticality_weight: float = 1.0,
    logistics_node_id: int | None = None,
) -> SupplierRelationship:
    result = await session.execute(
        select(SupplierRelationship).where(
            SupplierRelationship.customer_id == customer_id,
            SupplierRelationship.supplier_id == supplier_id,
            SupplierRelationship.dependency_category == dependency_category,
        )
    )
    rel = result.scalar_one_or_none()
    if rel is None:
        rel = SupplierRelationship(
            customer_id=customer_id,
            supplier_id=supplier_id,
            dependency_category=dependency_category,
            estimated_revenue_impact_pct=estimated_revenue_impact_pct,
            criticality_weight=criticality_weight,
            logistics_node_id=logistics_node_id,
        )
        session.add(rel)
        await session.flush()
    return rel


async def _get_or_create_disruption(
    session: AsyncSession,
    *,
    source: str,
    external_event_id: str,
    severity: str,
    event_type: str,
    summary: str,
    detected_at: datetime,
    logistics_node_id: int | None = None,
    affected_company_id: int | None = None,
    raw_payload: dict | None = None,
) -> DisruptionEvent:
    result = await session.execute(
        select(DisruptionEvent).where(
            DisruptionEvent.source == source,
            DisruptionEvent.external_event_id == external_event_id,
        )
    )
    event = result.scalar_one_or_none()
    if event is None:
        event = DisruptionEvent(
            source=source,
            external_event_id=external_event_id,
            severity=severity,
            event_type=event_type,
            summary=summary,
            detected_at=detected_at,
            logistics_node_id=logistics_node_id,
            affected_company_id=affected_company_id,
            is_active=True,
            raw_payload=raw_payload,
        )
        session.add(event)
        await session.flush()
    return event


async def seed_mock_data(session: AsyncSession, *, only_if_empty: bool = False) -> None:
    """Populate NVDA, AAPL, and TSLA with multi-tier suppliers, nodes, and disruptions."""
    if only_if_empty:
        count = await session.scalar(select(func.count(Company.id)))
        if count and count > 0:
            return

    # --- Logistics Nodes ---
    kaohsiung = await _get_or_create_node(
        session,
        name="Port of Kaohsiung",
        node_type="port",
        country="TW",
        hub_code="TWKHH",
        region="East Asia",
    )
    hsinchu_fab = await _get_or_create_node(
        session,
        name="Hsinchu Science Park",
        node_type="fab_cluster",
        country="TW",
        hub_code="TWHSP",
        region="East Asia",
    )
    yokohama = await _get_or_create_node(
        session,
        name="Port of Yokohama",
        node_type="port",
        country="JP",
        hub_code="JPYOK",
        region="East Asia",
    )
    shanghai = await _get_or_create_node(
        session,
        name="Port of Shanghai",
        node_type="port",
        country="CN",
        hub_code="CNSHA",
        region="East Asia",
    )
    yantian = await _get_or_create_node(
        session,
        name="Port of Yantian",
        node_type="port",
        country="CN",
        hub_code="CNYTN",
        region="East Asia",
    )
    ercot = await _get_or_create_node(
        session,
        name="ERCOT Central Grid",
        node_type="power_grid",
        country="US",
        hub_code="ERCOT-C",
        region="North America",
    )
    los_angeles = await _get_or_create_node(
        session,
        name="Port of Los Angeles",
        node_type="port",
        country="US",
        hub_code="USLAX",
        region="North America",
    )
    rotterdam = await _get_or_create_node(
        session,
        name="Port of Rotterdam",
        node_type="port",
        country="NL",
        hub_code="NLRTM",
        region="Europe",
    )

    # --- Public Companies ---
    nvda = await _get_or_create_company(
        session,
        name="NVIDIA Corporation",
        ticker="NVDA",
        entity_type="public_company",
        sector="Semiconductors",
        country="US",
    )
    aapl = await _get_or_create_company(
        session,
        name="Apple Inc.",
        ticker="AAPL",
        entity_type="public_company",
        sector="Consumer Technology",
        country="US",
    )
    tsla = await _get_or_create_company(
        session,
        name="Tesla, Inc.",
        ticker="TSLA",
        entity_type="public_company",
        sector="Automotive",
        country="US",
    )

    # --- NVDA Multi-Tier Suppliers ---
    tsmc_ops = await _get_or_create_company(
        session,
        name="Taiwan Semiconductor Manufacturing Foundry Ops",
        entity_type="private_supplier",
        sector="Semiconductors",
        country="TW",
        primary_node_id=hsinchu_fab.id,
    )
    hsinchu_chem = await _get_or_create_company(
        session,
        name="Hsinchu Specialty Chemicals Ltd.",
        entity_type="private_supplier",
        sector="Semiconductors",
        country="TW",
        primary_node_id=kaohsiung.id,
    )
    kyoto_substrates = await _get_or_create_company(
        session,
        name="Kyoto Precision Substrates Co.",
        entity_type="private_supplier",
        sector="Semiconductors",
        country="JP",
        primary_node_id=yokohama.id,
    )

    await _get_or_create_relationship(
        session,
        customer_id=nvda.id,
        supplier_id=tsmc_ops.id,
        dependency_category="advanced_wafer_fabrication",
        estimated_revenue_impact_pct=42.0,
        criticality_weight=1.0,
        logistics_node_id=hsinchu_fab.id,
    )
    await _get_or_create_relationship(
        session,
        customer_id=tsmc_ops.id,
        supplier_id=hsinchu_chem.id,
        dependency_category="photoresist_materials",
        estimated_revenue_impact_pct=14.5,
        criticality_weight=0.95,
        logistics_node_id=kaohsiung.id,
    )
    await _get_or_create_relationship(
        session,
        customer_id=tsmc_ops.id,
        supplier_id=kyoto_substrates.id,
        dependency_category="ic_packaging_substrates",
        estimated_revenue_impact_pct=8.5,
        criticality_weight=0.8,
        logistics_node_id=yokohama.id,
    )

    # --- AAPL Multi-Tier Suppliers ---
    zhengzhou_assembly = await _get_or_create_company(
        session,
        name="Zhengzhou Precision Assembly Ltd.",
        entity_type="private_supplier",
        sector="Consumer Technology",
        country="CN",
        primary_node_id=shanghai.id,
    )
    shenzhen_optics = await _get_or_create_company(
        session,
        name="Shenzhen Optical Modules Co.",
        entity_type="private_supplier",
        sector="Consumer Technology",
        country="CN",
        primary_node_id=yantian.id,
    )
    austin_rf = await _get_or_create_company(
        session,
        name="Austin RF Front-End Systems LLC",
        entity_type="private_supplier",
        sector="Consumer Technology",
        country="US",
        primary_node_id=ercot.id,
    )

    await _get_or_create_relationship(
        session,
        customer_id=aapl.id,
        supplier_id=zhengzhou_assembly.id,
        dependency_category="final_device_assembly",
        estimated_revenue_impact_pct=31.0,
        criticality_weight=0.95,
        logistics_node_id=shanghai.id,
    )
    await _get_or_create_relationship(
        session,
        customer_id=zhengzhou_assembly.id,
        supplier_id=shenzhen_optics.id,
        dependency_category="camera_optics",
        estimated_revenue_impact_pct=9.2,
        criticality_weight=0.75,
        logistics_node_id=yantian.id,
    )
    await _get_or_create_relationship(
        session,
        customer_id=aapl.id,
        supplier_id=austin_rf.id,
        dependency_category="rf_transceivers",
        estimated_revenue_impact_pct=6.5,
        criticality_weight=0.7,
        logistics_node_id=ercot.id,
    )

    # --- TSLA Multi-Tier Suppliers ---
    fremont_packs = await _get_or_create_company(
        session,
        name="Fremont Battery Pack Integrations",
        entity_type="private_supplier",
        sector="Automotive",
        country="US",
        primary_node_id=los_angeles.id,
    )
    atacama_lithium = await _get_or_create_company(
        session,
        name="Atacama Lithium Refining Corp.",
        entity_type="private_supplier",
        sector="Automotive",
        country="NL",
        primary_node_id=rotterdam.id,
    )
    nagoya_inverters = await _get_or_create_company(
        session,
        name="Nagoya SiC Inverter Components KK",
        entity_type="private_supplier",
        sector="Automotive",
        country="JP",
        primary_node_id=yokohama.id,
    )

    await _get_or_create_relationship(
        session,
        customer_id=tsla.id,
        supplier_id=fremont_packs.id,
        dependency_category="battery_pack_assembly",
        estimated_revenue_impact_pct=28.0,
        criticality_weight=0.95,
        logistics_node_id=los_angeles.id,
    )
    await _get_or_create_relationship(
        session,
        customer_id=fremont_packs.id,
        supplier_id=atacama_lithium.id,
        dependency_category="lithium_hydroxide",
        estimated_revenue_impact_pct=11.8,
        criticality_weight=0.85,
        logistics_node_id=rotterdam.id,
    )
    await _get_or_create_relationship(
        session,
        customer_id=fremont_packs.id,
        supplier_id=nagoya_inverters.id,
        dependency_category="power_electronics",
        estimated_revenue_impact_pct=10.4,
        criticality_weight=0.8,
        logistics_node_id=yokohama.id,
    )

    # --- Active Disruption Events ---
    await _get_or_create_disruption(
        session,
        source="AIS_maritime_feed",
        external_event_id="ais-twkhh-20261228",
        severity="high",
        event_type="port_congestion",
        summary="Vessel dwell time increased 4.2 days due to typhoon backlog.",
        detected_at=datetime(2026, 12, 28, 12, 0, 0, tzinfo=timezone.utc),
        logistics_node_id=kaohsiung.id,
        affected_company_id=hsinchu_chem.id,
        raw_payload={"dwell_days": 4.2, "hub_code": "TWKHH"},
    )
    await _get_or_create_disruption(
        session,
        source="customs_manifest_feed",
        external_event_id="cnytn-customs-20261228",
        severity="medium",
        event_type="customs_delay",
        summary="Enhanced export inspections added 2.4 days of clearance latency at Port of Yantian.",
        detected_at=datetime(2026, 12, 28, 10, 15, 0, tzinfo=timezone.utc),
        logistics_node_id=yantian.id,
        affected_company_id=shenzhen_optics.id,
        raw_payload={"clearance_delay_days": 2.4, "hub_code": "CNYTN"},
    )

    await session.commit()
