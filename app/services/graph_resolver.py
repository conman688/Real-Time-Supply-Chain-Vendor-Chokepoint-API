"""Multi-tier supply chain graph traversal and chokepoint risk scoring."""

from collections import deque
from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.models import Company, DisruptionEvent, LogisticsNode, SupplierRelationship
from app.schemas import (
    SEVERITY_RANK,
    ActiveAlert,
    AlertFeedItem,
    AlertsFeedResponse,
    DependencyExposure,
    DependencyLocation,
    ExposureResponse,
)

SEVERITY_WEIGHT: dict[str, float] = {
    "low": 0.25,
    "medium": 0.50,
    "high": 0.80,
    "critical": 1.00,
}


@dataclass(slots=True)
class _TraversedEdge:
    supplier: Company
    tier: int
    dependency_category: str
    estimated_revenue_impact_pct: float
    criticality_weight: float
    node: LogisticsNode | None


def _pick_most_severe_alert(events: list[DisruptionEvent]) -> DisruptionEvent | None:
    if not events:
        return None
    return max(
        events,
        key=lambda e: (SEVERITY_RANK.get(e.severity, 0), e.detected_at),
    )


def calculate_chokepoint_risk(dependencies: list[DependencyExposure]) -> float:
    """Compute bounded [0.0, 1.0] chokepoint risk via noisy-OR aggregation."""
    survival_prob = 1.0
    for dep in dependencies:
        if dep.active_alert is None:
            continue
        severity_w = SEVERITY_WEIGHT.get(dep.active_alert.severity, 0.25)
        impact_scale = min(1.0, max(0.0, dep.estimated_revenue_impact_pct) / 20.0)
        tier_factor = 1.0 / (1.0 + 0.1 * (dep.tier - 1))
        contribution = min(0.99, severity_w * (0.35 + 0.65 * impact_scale) * tier_factor)
        survival_prob *= 1.0 - contribution

    return round(min(1.0, max(0.0, 1.0 - survival_prob)), 2)


async def _load_graph_state(
    session: AsyncSession,
) -> tuple[
    dict[int, Company],
    dict[int, list[SupplierRelationship]],
    dict[int, list[DisruptionEvent]],
    dict[int, list[DisruptionEvent]],
]:
    companies_result = await session.execute(
        select(Company).options(selectinload(Company.primary_node))
    )
    companies = {c.id: c for c in companies_result.scalars().all()}

    rels_result = await session.execute(
        select(SupplierRelationship).options(
            selectinload(SupplierRelationship.supplier).selectinload(Company.primary_node),
            selectinload(SupplierRelationship.logistics_node),
        )
    )
    adj: dict[int, list[SupplierRelationship]] = {}
    for rel in rels_result.scalars().all():
        adj.setdefault(rel.customer_id, []).append(rel)

    events_result = await session.execute(
        select(DisruptionEvent)
        .where(DisruptionEvent.is_active.is_(True))
        .options(
            selectinload(DisruptionEvent.logistics_node),
            selectinload(DisruptionEvent.affected_company),
        )
    )
    by_node: dict[int, list[DisruptionEvent]] = {}
    by_company: dict[int, list[DisruptionEvent]] = {}
    for ev in events_result.scalars().all():
        if ev.logistics_node_id is not None:
            by_node.setdefault(ev.logistics_node_id, []).append(ev)
        if ev.affected_company_id is not None:
            by_company.setdefault(ev.affected_company_id, []).append(ev)

    return companies, adj, by_node, by_company


def _bfs_dependencies(
    root_id: int,
    adj: dict[int, list[SupplierRelationship]],
) -> list[_TraversedEdge]:
    """Traverse upstream supplier relationships with cycle protection."""
    visited: set[int] = {root_id}
    queue: deque[tuple[int, int]] = deque([(root_id, 0)])
    traversed: list[_TraversedEdge] = []

    while queue:
        current_id, depth = queue.popleft()
        for rel in adj.get(current_id, []):
            supplier = rel.supplier
            node = rel.logistics_node or supplier.primary_node
            next_tier = depth + 1
            traversed.append(
                _TraversedEdge(
                    supplier=supplier,
                    tier=next_tier,
                    dependency_category=rel.dependency_category,
                    estimated_revenue_impact_pct=rel.estimated_revenue_impact_pct,
                    criticality_weight=rel.criticality_weight,
                    node=node,
                )
            )
            if supplier.id not in visited:
                visited.add(supplier.id)
                queue.append((supplier.id, next_tier))

    return traversed


async def resolve_ticker_exposure(
    session: AsyncSession,
    ticker: str,
) -> ExposureResponse | None:
    """Build the full multi-tier exposure graph response for a public ticker."""
    normalized = ticker.strip().upper()
    root_result = await session.execute(select(Company).where(Company.ticker == normalized))
    root = root_result.scalar_one_or_none()
    if root is None:
        return None

    _companies, adj, by_node, by_company = await _load_graph_state(session)
    edges = _bfs_dependencies(root.id, adj)

    dependencies: list[DependencyExposure] = []
    unique_active_event_ids: set[int] = set()

    for edge in edges:
        candidate_events: dict[int, DisruptionEvent] = {}
        for ev in by_company.get(edge.supplier.id, []):
            candidate_events[ev.id] = ev
        if edge.node is not None:
            for ev in by_node.get(edge.node.id, []):
                candidate_events[ev.id] = ev

        top_event = _pick_most_severe_alert(list(candidate_events.values()))
        active_alert: ActiveAlert | None = None
        if candidate_events:
            unique_active_event_ids.update(candidate_events.keys())
        if top_event is not None:
            active_alert = ActiveAlert(
                severity=top_event.severity,  # type: ignore[arg-type]
                event_type=top_event.event_type,
                summary=top_event.summary,
                source=top_event.source,
                detected_at=top_event.detected_at,
            )

        location_country = edge.node.country if edge.node is not None else edge.supplier.country
        location_hub = edge.node.name if edge.node is not None else None

        dependencies.append(
            DependencyExposure(
                entity_name=edge.supplier.name,
                entity_type=edge.supplier.entity_type,
                tier=edge.tier,
                dependency_category=edge.dependency_category,
                estimated_revenue_impact_pct=edge.estimated_revenue_impact_pct,
                location=DependencyLocation(
                    country=location_country,
                    port_or_hub=location_hub,
                ),
                active_alert=active_alert,
            )
        )

    # Sort alerted dependencies first, then by severity, tier, and revenue impact.
    dependencies.sort(
        key=lambda d: (
            0 if d.active_alert is not None else 1,
            -SEVERITY_RANK.get(d.active_alert.severity, 0) if d.active_alert else 0,
            d.tier,
            -d.estimated_revenue_impact_pct,
        )
    )

    return ExposureResponse(
        ticker=normalized,
        company_name=root.name,
        overall_chokepoint_risk=calculate_chokepoint_risk(dependencies),
        active_disruptions_count=len(unique_active_event_ids),
        dependencies=dependencies,
    )


async def get_alerts_feed(
    session: AsyncSession,
    min_severity: str | None = None,
    sector: str | None = None,
) -> AlertsFeedResponse:
    """Return active disruption alerts mapped to affected public tickers and sectors."""
    companies, adj, by_node, by_company = await _load_graph_state(session)

    # Map every public ticker to the set of supplier IDs and node IDs in its upstream graph.
    public_roots = [c for c in companies.values() if c.ticker]
    ticker_exposure_map: dict[int, tuple[set[int], set[int]]] = {}
    for root in public_roots:
        edges = _bfs_dependencies(root.id, adj)
        supplier_ids = {e.supplier.id for e in edges} | {root.id}
        node_ids = {e.node.id for e in edges if e.node is not None}
        if root.primary_node_id is not None:
            node_ids.add(root.primary_node_id)
        ticker_exposure_map[root.id] = (supplier_ids, node_ids)

    all_active: dict[int, DisruptionEvent] = {}
    for bucket in by_node.values():
        for ev in bucket:
            all_active[ev.id] = ev
    for bucket in by_company.values():
        for ev in bucket:
            all_active[ev.id] = ev

    # Include unlinked active disruptions as well.
    unlinked_result = await session.execute(
        select(DisruptionEvent)
        .where(DisruptionEvent.is_active.is_(True))
        .options(
            selectinload(DisruptionEvent.logistics_node),
            selectinload(DisruptionEvent.affected_company),
        )
    )
    for ev in unlinked_result.scalars().all():
        all_active[ev.id] = ev

    min_rank = SEVERITY_RANK.get(min_severity.lower(), 0) if min_severity else 0
    sector_filter = sector.strip().lower() if sector else None

    items: list[AlertFeedItem] = []
    for ev in all_active.values():
        if SEVERITY_RANK.get(ev.severity, 0) < min_rank:
            continue

        affected_tickers: list[str] = []
        sectors_set: set[str] = set()
        for root in public_roots:
            supplier_ids, node_ids = ticker_exposure_map[root.id]
            matches_company = ev.affected_company_id in supplier_ids if ev.affected_company_id else False
            matches_node = ev.logistics_node_id in node_ids if ev.logistics_node_id else False
            if matches_company or matches_node:
                assert root.ticker is not None
                affected_tickers.append(root.ticker)
                if root.sector:
                    sectors_set.add(root.sector)

        affected_tickers.sort()
        sectors = sorted(sectors_set)

        if sector_filter is not None:
            if not any(sector_filter in s.lower() for s in sectors):
                continue

        items.append(
            AlertFeedItem(
                id=ev.id,
                severity=ev.severity,  # type: ignore[arg-type]
                event_type=ev.event_type,
                summary=ev.summary,
                source=ev.source,
                detected_at=ev.detected_at,
                logistics_node=ev.logistics_node.name if ev.logistics_node else None,
                country=ev.logistics_node.country
                if ev.logistics_node
                else (ev.affected_company.country if ev.affected_company else None),
                affected_entity=ev.affected_company.name if ev.affected_company else None,
                affected_tickers=affected_tickers,
                sectors=sectors,
            )
        )

    items.sort(
        key=lambda item: (-SEVERITY_RANK.get(item.severity, 0), item.detected_at),
        reverse=False,
    )
    return AlertsFeedResponse(count=len(items), alerts=items)
