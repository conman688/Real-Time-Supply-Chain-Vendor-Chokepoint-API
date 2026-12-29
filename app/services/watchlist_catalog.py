"""Idempotent extended watchlist catalog expanding the graph from 3 to 18 public tickers.

Keeps ``app/services/ingestion_mock.py`` unchanged as the minimal 3-ticker baseline
fixture while letting users load a shared multi-tier chokepoint graph spanning
Semiconductors, Consumer Technology, Automotive, and Pharmaceuticals.

Run directly on demand:
    python -m app.services.watchlist_catalog
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import dispose_engine, get_session_factory, init_db
from app.models import Company, LogisticsNode, SupplierRelationship
from app.services.ingestion_mock import (
    _get_or_create_company,
    _get_or_create_node,
    _get_or_create_relationship,
    seed_mock_data,
)

# Verified 10-digit zero-padded SEC EDGAR CIKs for all 18 tracked public tickers.
EXTENDED_SEC_CIKS: dict[str, str] = {
    # Semiconductors
    "NVDA": "0001045810",
    "AMD": "0000002488",
    "INTC": "0000050863",
    "AVGO": "0001730168",
    "QCOM": "0000804328",
    "MU": "0000723125",
    # Consumer Technology
    "AAPL": "0000320193",
    "MSFT": "0000789019",
    "GOOGL": "0001652044",
    "AMZN": "0001018724",
    "DELL": "0001571996",
    # Automotive
    "TSLA": "0001318605",
    "GM": "0001467858",
    "F": "0000037996",
    "RIVN": "0001874178",
    # Pharmaceuticals
    "JNJ": "0000200406",
    "PFE": "0000078003",
    "LLY": "0000059478",
}


@dataclass(frozen=True, slots=True)
class _NodeSpec:
    name: str
    node_type: str
    country: str
    hub_code: str
    region: str


@dataclass(frozen=True, slots=True)
class _CompanySpec:
    name: str
    entity_type: str
    country: str
    sector: str
    ticker: str | None = None
    primary_node: str | None = None
    cik: str | None = None


@dataclass(frozen=True, slots=True)
class _EdgeSpec:
    customer_name: str
    supplier_name: str
    dependency_category: str
    estimated_revenue_impact_pct: float
    criticality_weight: float
    logistics_node: str | None = None


_EXTRA_NODES: tuple[_NodeSpec, ...] = (
    _NodeSpec("Port of Busan", "port", "KR", "KRPUS", "East Asia"),
    _NodeSpec("Port of Singapore", "port", "SG", "SGSIN", "Southeast Asia"),
    _NodeSpec("Penang Semiconductor Hub", "fab_cluster", "MY", "MYPEN", "Southeast Asia"),
    _NodeSpec("Hyderabad Pharma Corridor", "fab_cluster", "IN", "INHYD", "South Asia"),
    _NodeSpec("Port of Antwerp", "port", "BE", "BEANR", "Europe"),
    _NodeSpec("Port of Savannah", "port", "US", "USSAV", "North America"),
)

_EXTRA_COMPANIES: tuple[_CompanySpec, ...] = (
    # --- Public Tickers (15 new; 18 total with NVDA, AAPL, TSLA) ---
    _CompanySpec("Advanced Micro Devices, Inc.", "public_company", "US", "Semiconductors", "AMD", cik=EXTENDED_SEC_CIKS["AMD"]),
    _CompanySpec("Intel Corporation", "public_company", "US", "Semiconductors", "INTC", cik=EXTENDED_SEC_CIKS["INTC"]),
    _CompanySpec("Broadcom Inc.", "public_company", "US", "Semiconductors", "AVGO", cik=EXTENDED_SEC_CIKS["AVGO"]),
    _CompanySpec("QUALCOMM Incorporated", "public_company", "US", "Semiconductors", "QCOM", cik=EXTENDED_SEC_CIKS["QCOM"]),
    _CompanySpec("Micron Technology, Inc.", "public_company", "US", "Semiconductors", "MU", cik=EXTENDED_SEC_CIKS["MU"]),
    _CompanySpec("Microsoft Corporation", "public_company", "US", "Consumer Technology", "MSFT", cik=EXTENDED_SEC_CIKS["MSFT"]),
    _CompanySpec("Alphabet Inc.", "public_company", "US", "Consumer Technology", "GOOGL", cik=EXTENDED_SEC_CIKS["GOOGL"]),
    _CompanySpec("Amazon.com, Inc.", "public_company", "US", "Consumer Technology", "AMZN", cik=EXTENDED_SEC_CIKS["AMZN"]),
    _CompanySpec("Dell Technologies Inc.", "public_company", "US", "Consumer Technology", "DELL", cik=EXTENDED_SEC_CIKS["DELL"]),
    _CompanySpec("General Motors Company", "public_company", "US", "Automotive", "GM", cik=EXTENDED_SEC_CIKS["GM"]),
    _CompanySpec("Ford Motor Company", "public_company", "US", "Automotive", "F", cik=EXTENDED_SEC_CIKS["F"]),
    _CompanySpec("Rivian Automotive, Inc.", "public_company", "US", "Automotive", "RIVN", cik=EXTENDED_SEC_CIKS["RIVN"]),
    _CompanySpec("Johnson & Johnson", "public_company", "US", "Pharmaceuticals", "JNJ", cik=EXTENDED_SEC_CIKS["JNJ"]),
    _CompanySpec("Pfizer Inc.", "public_company", "US", "Pharmaceuticals", "PFE", cik=EXTENDED_SEC_CIKS["PFE"]),
    _CompanySpec("Eli Lilly and Company", "public_company", "US", "Pharmaceuticals", "LLY", cik=EXTENDED_SEC_CIKS["LLY"]),
    # --- Shared Private Multi-Tier Suppliers ---
    _CompanySpec("Busan HBM Memory Packaging Co.", "private_supplier", "KR", "Semiconductors", primary_node="Port of Busan"),
    _CompanySpec("Penang OSAT Test & Assembly Sdn. Bhd.", "private_supplier", "MY", "Semiconductors", primary_node="Penang Semiconductor Hub"),
    _CompanySpec("Tokyo Wafer Silicon Materials KK", "private_supplier", "JP", "Semiconductors", primary_node="Port of Yokohama"),
    _CompanySpec("Midwest EV Powertrain Cells LLC", "private_supplier", "US", "Automotive", primary_node="Port of Savannah"),
    _CompanySpec("Hyderabad Active API Synthesis Pvt.", "private_supplier", "IN", "Pharmaceuticals", primary_node="Hyderabad Pharma Corridor"),
    _CompanySpec("Antwerp Sterile Vial & Excipient NV", "private_supplier", "BE", "Pharmaceuticals", primary_node="Port of Antwerp"),
    _CompanySpec("Malacca Cold-Chain Logistics Pte.", "private_supplier", "SG", "Logistics", primary_node="Port of Singapore"),
)

_SHARED_EDGES: tuple[_EdgeSpec, ...] = (
    # --- Semiconductors sharing TSMC Ops / Hsinchu / Kaohsiung / Busan / Penang ---
    _EdgeSpec("Advanced Micro Devices, Inc.", "Taiwan Semiconductor Manufacturing Foundry Ops", "advanced_wafer_fabrication", 38.0, 1.0, "Hsinchu Science Park"),
    _EdgeSpec("Broadcom Inc.", "Taiwan Semiconductor Manufacturing Foundry Ops", "custom_asic_foundry", 29.0, 0.95, "Hsinchu Science Park"),
    _EdgeSpec("QUALCOMM Incorporated", "Taiwan Semiconductor Manufacturing Foundry Ops", "mobile_soc_foundry", 34.0, 0.95, "Hsinchu Science Park"),
    _EdgeSpec("Apple Inc.", "Taiwan Semiconductor Manufacturing Foundry Ops", "apple_silicon_foundry", 26.0, 0.95, "Hsinchu Science Park"),
    _EdgeSpec("NVIDIA Corporation", "Busan HBM Memory Packaging Co.", "hbm_memory_packaging", 22.0, 0.9, "Port of Busan"),
    _EdgeSpec("Advanced Micro Devices, Inc.", "Busan HBM Memory Packaging Co.", "hbm_memory_packaging", 19.0, 0.85, "Port of Busan"),
    _EdgeSpec("Intel Corporation", "Penang OSAT Test & Assembly Sdn. Bhd.", "chip_packaging_test", 18.0, 0.85, "Penang Semiconductor Hub"),
    _EdgeSpec("Broadcom Inc.", "Penang OSAT Test & Assembly Sdn. Bhd.", "chip_packaging_test", 15.0, 0.8, "Penang Semiconductor Hub"),
    _EdgeSpec("QUALCOMM Incorporated", "Penang OSAT Test & Assembly Sdn. Bhd.", "rf_packaging_test", 14.5, 0.8, "Penang Semiconductor Hub"),
    _EdgeSpec("Intel Corporation", "Tokyo Wafer Silicon Materials KK", "raw_silicon_wafers", 11.5, 0.8, "Port of Yokohama"),
    _EdgeSpec("Micron Technology, Inc.", "Tokyo Wafer Silicon Materials KK", "raw_silicon_wafers", 16.0, 0.85, "Port of Yokohama"),
    _EdgeSpec("Taiwan Semiconductor Manufacturing Foundry Ops", "Tokyo Wafer Silicon Materials KK", "epitaxial_silicon_wafers", 12.0, 0.85, "Port of Yokohama"),
    _EdgeSpec("Penang OSAT Test & Assembly Sdn. Bhd.", "Malacca Cold-Chain Logistics Pte.", "regional_freight_corridor", 7.5, 0.65, "Port of Singapore"),
    # --- Cloud / Enterprise Tech sharing HBM & OSAT corridors ---
    _EdgeSpec("Microsoft Corporation", "Busan HBM Memory Packaging Co.", "ai_datacenter_memory", 12.5, 0.85, "Port of Busan"),
    _EdgeSpec("Alphabet Inc.", "Busan HBM Memory Packaging Co.", "tpu_memory_modules", 11.0, 0.8, "Port of Busan"),
    _EdgeSpec("Amazon.com, Inc.", "Busan HBM Memory Packaging Co.", "cloud_accelerator_memory", 10.5, 0.8, "Port of Busan"),
    _EdgeSpec("Dell Technologies Inc.", "Penang OSAT Test & Assembly Sdn. Bhd.", "server_motherboard_components", 14.0, 0.8, "Penang Semiconductor Hub"),
    _EdgeSpec("Dell Technologies Inc.", "Zhengzhou Precision Assembly Ltd.", "laptop_final_assembly", 24.0, 0.9, "Port of Shanghai"),
    # --- Automotive sharing lithium refining & Savannah cell corridor ---
    _EdgeSpec("General Motors Company", "Midwest EV Powertrain Cells LLC", "ev_battery_cells", 17.5, 0.9, "Port of Savannah"),
    _EdgeSpec("Ford Motor Company", "Midwest EV Powertrain Cells LLC", "ev_battery_cells", 16.0, 0.85, "Port of Savannah"),
    _EdgeSpec("Rivian Automotive, Inc.", "Midwest EV Powertrain Cells LLC", "ev_battery_cells", 31.0, 0.95, "Port of Savannah"),
    _EdgeSpec("Midwest EV Powertrain Cells LLC", "Atacama Lithium Refining Corp.", "lithium_hydroxide", 13.5, 0.85, "Port of Rotterdam"),
    _EdgeSpec("General Motors Company", "Nagoya SiC Inverter Components KK", "power_electronics", 9.0, 0.75, "Port of Yokohama"),
    _EdgeSpec("Ford Motor Company", "Nagoya SiC Inverter Components KK", "power_electronics", 8.5, 0.75, "Port of Yokohama"),
    # --- Pharmaceuticals sharing API synthesis, Antwerp vials & Singapore cold-chain ---
    _EdgeSpec("Johnson & Johnson", "Hyderabad Active API Synthesis Pvt.", "active_pharmaceutical_ingredients", 18.0, 0.9, "Hyderabad Pharma Corridor"),
    _EdgeSpec("Pfizer Inc.", "Hyderabad Active API Synthesis Pvt.", "active_pharmaceutical_ingredients", 21.0, 0.9, "Hyderabad Pharma Corridor"),
    _EdgeSpec("Eli Lilly and Company", "Hyderabad Active API Synthesis Pvt.", "biologics_intermediates", 15.5, 0.85, "Hyderabad Pharma Corridor"),
    _EdgeSpec("Johnson & Johnson", "Antwerp Sterile Vial & Excipient NV", "sterile_fill_finish_packaging", 10.5, 0.8, "Port of Antwerp"),
    _EdgeSpec("Pfizer Inc.", "Antwerp Sterile Vial & Excipient NV", "sterile_fill_finish_packaging", 12.0, 0.85, "Port of Antwerp"),
    _EdgeSpec("Eli Lilly and Company", "Antwerp Sterile Vial & Excipient NV", "injectable_vial_packaging", 14.0, 0.85, "Port of Antwerp"),
    _EdgeSpec("Hyderabad Active API Synthesis Pvt.", "Malacca Cold-Chain Logistics Pte.", "cold_chain_api_freight", 9.5, 0.75, "Port of Singapore"),
)


async def seed_extended_watchlist(session: AsyncSession) -> dict[str, int]:
    """Idempotently load the 18-ticker, 14-hub cross-company chokepoint graph."""
    await seed_mock_data(session, only_if_empty=False)

    # Load existing nodes and companies into name maps.
    nodes: dict[str, LogisticsNode] = {
        n.name: n for n in (await session.execute(select(LogisticsNode))).scalars().all()
    }
    for spec in _EXTRA_NODES:
        nodes[spec.name] = await _get_or_create_node(
            session,
            name=spec.name,
            node_type=spec.node_type,
            country=spec.country,
            hub_code=spec.hub_code,
            region=spec.region,
        )

    companies: dict[str, Company] = {
        c.name: c for c in (await session.execute(select(Company))).scalars().all()
    }
    # Ensure baseline public tickers also carry verified CIK metadata when present.
    for company in companies.values():
        if company.ticker and company.ticker in EXTENDED_SEC_CIKS:
            meta = dict(company.metadata_json or {})
            if meta.get("cik") != EXTENDED_SEC_CIKS[company.ticker]:
                meta["cik"] = EXTENDED_SEC_CIKS[company.ticker]
                company.metadata_json = meta

    for spec in _EXTRA_COMPANIES:
        primary_node_id = nodes[spec.primary_node].id if spec.primary_node else None
        company = await _get_or_create_company(
            session,
            name=spec.name,
            entity_type=spec.entity_type,
            country=spec.country,
            ticker=spec.ticker,
            sector=spec.sector,
            primary_node_id=primary_node_id,
        )
        if spec.cik:
            meta = dict(company.metadata_json or {})
            if meta.get("cik") != spec.cik:
                meta["cik"] = spec.cik
                company.metadata_json = meta
        companies[spec.name] = company

    for edge in _SHARED_EDGES:
        customer = companies[edge.customer_name]
        supplier = companies[edge.supplier_name]
        node_id = nodes[edge.logistics_node].id if edge.logistics_node else None
        await _get_or_create_relationship(
            session,
            customer_id=customer.id,
            supplier_id=supplier.id,
            dependency_category=edge.dependency_category,
            estimated_revenue_impact_pct=edge.estimated_revenue_impact_pct,
            criticality_weight=edge.criticality_weight,
            logistics_node_id=node_id,
        )

    await session.commit()

    total_companies = int(await session.scalar(select(func.count(Company.id))) or 0)
    public_tickers = int(
        await session.scalar(select(func.count(Company.id)).where(Company.ticker.is_not(None))) or 0
    )
    total_nodes = int(await session.scalar(select(func.count(LogisticsNode.id))) or 0)
    total_edges = int(await session.scalar(select(func.count(SupplierRelationship.id))) or 0)

    return {
        "companies": total_companies,
        "public_tickers": public_tickers,
        "logistics_nodes": total_nodes,
        "supplier_relationships": total_edges,
    }


async def _cli_main() -> None:
    await init_db()
    try:
        session_factory = get_session_factory()
        async with session_factory() as session:
            summary = await seed_extended_watchlist(session)
            print(
                f"Extended watchlist loaded: public_tickers={summary['public_tickers']} "
                f"companies={summary['companies']} nodes={summary['logistics_nodes']} "
                f"relationships={summary['supplier_relationships']}"
            )
    finally:
        await dispose_engine()


def main() -> None:
    asyncio.run(_cli_main())


if __name__ == "__main__":
    main()
