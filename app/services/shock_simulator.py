"""Read-only 'what-if' shock simulator estimating cross-company blast radius."""

from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy.ext.asyncio import AsyncSession

from app.schemas import (
    SEVERITY_RANK,
    ActiveAlert,
    DependencyExposure,
    DependencyLocation,
    ShockSimulationRequest,
    ShockSimulationResponse,
    SimulatedDependencyHit,
    SimulatedTickerImpact,
)
from app.services.entity_resolver import resolve_entities_with_confidence
from app.services.graph_resolver import (
    _bfs_dependencies,
    _load_graph_state,
    _pick_most_severe_alert,
    calculate_chokepoint_risk,
)


async def simulate_shock(
    session: AsyncSession,
    request: ShockSimulationRequest,
) -> ShockSimulationResponse:
    """Simulate outages at nodes/companies and return ranked ticker risk deltas.

    Does not write to the database. Reuses the exact BFS traversal and noisy-OR
    chokepoint risk calculation from ``app/services/graph_resolver.py``.
    """
    resolved_node_ids: set[int] = set()
    resolved_node_names: dict[int, str] = {}
    resolved_company_ids: set[int] = set()
    resolved_company_names: dict[int, str] = {}
    unresolved: list[str] = []

    for raw_name in request.node_names:
        target = raw_name.strip()
        if not target:
            continue
        res = await resolve_entities_with_confidence(session, logistics_node_name=target)
        if res.node is not None:
            resolved_node_ids.add(res.node.id)
            resolved_node_names[res.node.id] = res.node.name
        else:
            unresolved.append(target)

    for raw_code in request.hub_codes:
        target = raw_code.strip()
        if not target:
            continue
        res = await resolve_entities_with_confidence(session, hub_code=target)
        if res.node is not None:
            resolved_node_ids.add(res.node.id)
            resolved_node_names[res.node.id] = res.node.name
        else:
            unresolved.append(target)

    for raw_comp in request.company_names:
        target = raw_comp.strip()
        if not target:
            continue
        res = await resolve_entities_with_confidence(session, company_name=target)
        if res.company is not None:
            resolved_company_ids.add(res.company.id)
            resolved_company_names[res.company.id] = res.company.name
        else:
            unresolved.append(target)

    for raw_ticker in request.tickers:
        target = raw_ticker.strip().upper()
        if not target:
            continue
        res = await resolve_entities_with_confidence(session, ticker=target)
        if res.company is not None:
            resolved_company_ids.add(res.company.id)
            resolved_company_names[res.company.id] = res.company.name
        else:
            unresolved.append(target)

    if not resolved_node_ids and not resolved_company_ids:
        return ShockSimulationResponse(
            severity=request.severity,
            event_type=request.event_type,
            resolved_nodes=[],
            resolved_companies=[],
            unresolved_targets=unresolved,
            affected_tickers_count=0,
            impacts=[],
        )

    companies, adj, by_node, by_company = await _load_graph_state(session)
    sector_filter = request.sector.strip().lower() if request.sector else None
    sim_now = datetime.now(timezone.utc)
    sim_alert = ActiveAlert(
        severity=request.severity,
        event_type=request.event_type,
        summary="Hypothetical simulated supply chain disruption.",
        source="shock_simulator",
        detected_at=sim_now,
    )

    impacts: list[SimulatedTickerImpact] = []

    for root in companies.values():
        if not root.ticker:
            continue
        if sector_filter and not (root.sector and sector_filter in root.sector.lower()):
            continue

        edges = _bfs_dependencies(root.id, adj)
        baseline_deps: list[DependencyExposure] = []
        simulated_deps: list[DependencyExposure] = []
        baseline_event_ids: set[int] = set()
        hits: list[SimulatedDependencyHit] = []
        exposed_pct_sum = 0.0
        hit_any = False

        for edge in edges:
            candidate_events = {
                ev.id: ev for ev in by_company.get(edge.supplier.id, [])
            }
            if edge.node is not None:
                for ev in by_node.get(edge.node.id, []):
                    candidate_events[ev.id] = ev

            top_event = _pick_most_severe_alert(list(candidate_events.values()))
            base_alert: ActiveAlert | None = None
            if top_event is not None:
                baseline_event_ids.add(top_event.id)
                base_alert = ActiveAlert(
                    severity=top_event.severity,  # type: ignore[arg-type]
                    event_type=top_event.event_type,
                    summary=top_event.summary,
                    source=top_event.source,
                    detected_at=top_event.detected_at,
                )

            loc = DependencyLocation(
                country=edge.node.country if edge.node is not None else edge.supplier.country,
                port_or_hub=edge.node.name if edge.node is not None else None,
            )
            baseline_deps.append(
                DependencyExposure(
                    entity_name=edge.supplier.name,
                    entity_type=edge.supplier.entity_type,
                    tier=edge.tier,
                    dependency_category=edge.dependency_category,
                    estimated_revenue_impact_pct=edge.estimated_revenue_impact_pct,
                    location=loc,
                    active_alert=base_alert,
                )
            )

            edge_hit = edge.supplier.id in resolved_company_ids or (
                edge.node is not None and edge.node.id in resolved_node_ids
            )
            if edge_hit:
                hit_any = True
                exposed_pct_sum += edge.estimated_revenue_impact_pct
                hits.append(
                    SimulatedDependencyHit(
                        entity_name=edge.supplier.name,
                        tier=edge.tier,
                        dependency_category=edge.dependency_category,
                        estimated_revenue_impact_pct=edge.estimated_revenue_impact_pct,
                        port_or_hub=edge.node.name if edge.node is not None else None,
                    )
                )
                if (
                    base_alert is None
                    or SEVERITY_RANK.get(sim_alert.severity, 0)
                    >= SEVERITY_RANK.get(base_alert.severity, 0)
                ):
                    effective_alert: ActiveAlert | None = sim_alert
                else:
                    effective_alert = base_alert
            else:
                effective_alert = base_alert

            simulated_deps.append(
                DependencyExposure(
                    entity_name=edge.supplier.name,
                    entity_type=edge.supplier.entity_type,
                    tier=edge.tier,
                    dependency_category=edge.dependency_category,
                    estimated_revenue_impact_pct=edge.estimated_revenue_impact_pct,
                    location=loc,
                    active_alert=effective_alert,
                )
            )

        if not hit_any:
            continue

        baseline_risk = calculate_chokepoint_risk(baseline_deps)
        simulated_risk = calculate_chokepoint_risk(simulated_deps)
        delta = round(max(0.0, simulated_risk - baseline_risk), 2)

        hits.sort(key=lambda h: (h.tier, -h.estimated_revenue_impact_pct))
        impacts.append(
            SimulatedTickerImpact(
                ticker=root.ticker,
                company_name=root.name,
                sector=root.sector,
                baseline_risk=baseline_risk,
                simulated_risk=simulated_risk,
                risk_delta=delta,
                baseline_active_disruptions=len(baseline_event_ids),
                simulated_active_disruptions=len(baseline_event_ids) + 1,
                exposed_revenue_impact_pct=round(min(100.0, exposed_pct_sum), 2),
                impacted_dependencies=hits,
            )
        )

    impacts.sort(
        key=lambda i: (-i.risk_delta, -i.simulated_risk, -i.exposed_revenue_impact_pct, i.ticker)
    )

    return ShockSimulationResponse(
        severity=request.severity,
        event_type=request.event_type,
        resolved_nodes=sorted(resolved_node_names.values()),
        resolved_companies=sorted(resolved_company_names.values()),
        unresolved_targets=unresolved,
        affected_tickers_count=len(impacts),
        impacts=impacts,
    )
