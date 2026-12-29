"""Entity and logistics-node resolution with normalization, aliases, and fuzzy matching."""

import re
from dataclasses import dataclass
from difflib import SequenceMatcher

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Company, LogisticsNode

_LEGAL_SUFFIXES = frozenset(
    {
        "ltd",
        "limited",
        "inc",
        "incorporated",
        "corp",
        "corporation",
        "llc",
        "llp",
        "co",
        "company",
        "kk",
        "gmbh",
        "ag",
        "sa",
        "nv",
        "bv",
        "plc",
        "holdings",
    }
)

NODE_ALIASES: dict[str, tuple[str, ...]] = {
    "Port of Los Angeles": ("port of la", "la/lb", "san pedro bay", "pier 400", "uslax"),
    "Port of Rotterdam": ("rotterdam", "maasvlakte", "maasvlakte ii", "europoort", "nlrtm"),
    "Port of Kaohsiung": ("kaohsiung", "kaohsiung port", "twkhh"),
    "Hsinchu Science Park": ("hsinchu fab", "hsinchu park", "twhsp"),
    "Port of Yokohama": ("yokohama", "jpyok"),
    "Port of Shanghai": ("shanghai port", "yangshan", "cnsha"),
    "Port of Yantian": ("yantian", "shenzhen yantian", "cnytn"),
    "ERCOT Central Grid": ("ercot", "ercot central", "austin grid", "austin substation", "ercot-c"),
    "Port of Busan": ("busan", "busan port", "pusan", "krpus"),
    "Port of Singapore": ("singapore port", "tuas port", "malacca strait", "sgsin"),
    "Penang Semiconductor Hub": ("penang", "bayan lepas", "penang osat", "mypen"),
    "Hyderabad Pharma Corridor": ("hyderabad", "genome valley", "inhyd"),
    "Port of Antwerp": ("antwerp", "antwerp-bruges", "beanr"),
    "Port of Savannah": ("savannah", "garden city terminal", "ussav"),
}

COMPANY_ALIASES: dict[str, tuple[str, ...]] = {
    "NVIDIA Corporation": ("nvidia", "nvda"),
    "Apple Inc.": ("apple", "aapl"),
    "Tesla, Inc.": ("tesla", "tsla"),
    "Taiwan Semiconductor Manufacturing Foundry Ops": ("tsmc", "tsmc foundry", "fab 18"),
    "Hsinchu Specialty Chemicals Ltd.": ("hsinchu chemicals", "hsinchu specialty chem"),
    "Kyoto Precision Substrates Co.": ("kyoto substrates",),
    "Zhengzhou Precision Assembly Ltd.": ("zhengzhou assembly",),
    "Shenzhen Optical Modules Co.": ("shenzhen optics",),
    "Austin RF Front-End Systems LLC": ("austin rf",),
    "Fremont Battery Pack Integrations": ("fremont battery", "fremont packs"),
    "Atacama Lithium Refining Corp.": ("atacama lithium",),
    "Nagoya SiC Inverter Components KK": ("nagoya sic", "nagoya inverter"),
    "Busan HBM Memory Packaging Co.": ("busan hbm", "hbm packaging"),
    "Penang OSAT Test & Assembly Sdn. Bhd.": ("penang osat", "penang assembly"),
    "Tokyo Wafer Silicon Materials KK": ("tokyo wafer", "tokyo silicon"),
    "Midwest EV Powertrain Cells LLC": ("midwest ev cells", "savannah battery"),
    "Hyderabad Active API Synthesis Pvt.": ("hyderabad api", "hyderabad synthesis"),
    "Antwerp Sterile Vial & Excipient NV": ("antwerp vial", "antwerp sterile"),
    "Malacca Cold-Chain Logistics Pte.": ("malacca cold chain", "singapore cold chain"),
}

_PUNCT_RE = re.compile(r"[^a-z0-9]+")


def normalize_entity_name(value: str) -> str:
    """Lowercase, strip punctuation, and remove common corporate legal suffixes."""
    cleaned = _PUNCT_RE.sub(" ", value.lower()).strip()
    if not cleaned:
        return ""
    tokens = [tok for tok in cleaned.split() if tok not in _LEGAL_SUFFIXES]
    return " ".join(tokens) if tokens else cleaned


def _fuzzy_score(query_norm: str, candidate_norm: str) -> float:
    if not query_norm or not candidate_norm:
        return 0.0
    if query_norm == candidate_norm:
        return 1.0
    ratio = SequenceMatcher(None, query_norm, candidate_norm).ratio()
    q_tokens = set(query_norm.split())
    c_tokens = set(candidate_norm.split())
    if q_tokens and c_tokens:
        overlap = len(q_tokens & c_tokens) / max(len(q_tokens), len(c_tokens))
        return max(ratio, 0.55 * ratio + 0.45 * overlap)
    return ratio


@dataclass(slots=True)
class ResolutionResult:
    node: LogisticsNode | None = None
    company: Company | None = None
    node_confidence: float = 0.0
    company_confidence: float = 0.0
    node_match_method: str | None = None
    company_match_method: str | None = None


def _match_node(
    nodes: list[LogisticsNode],
    *,
    hub_code: str | None,
    logistics_node_name: str | None,
    free_text: str | None,
    fuzzy_threshold: float,
) -> tuple[LogisticsNode | None, float, str | None]:
    if hub_code:
        target_code = hub_code.strip().upper()
        for node in nodes:
            if node.hub_code and node.hub_code.upper() == target_code:
                return node, 1.0, "hub_code"

    if logistics_node_name:
        raw_target = logistics_node_name.strip().lower()
        norm_target = normalize_entity_name(logistics_node_name)

        for node in nodes:
            if node.name.lower() == raw_target:
                return node, 1.0, "exact_name"

        for node in nodes:
            if normalize_entity_name(node.name) == norm_target and norm_target:
                return node, 0.96, "normalized_name"
            aliases = NODE_ALIASES.get(node.name, ())
            if raw_target in aliases or norm_target in {normalize_entity_name(a) for a in aliases}:
                return node, 0.93, "alias"

        best_node: LogisticsNode | None = None
        best_score = 0.0
        for node in nodes:
            score = _fuzzy_score(norm_target, normalize_entity_name(node.name))
            for alias in NODE_ALIASES.get(node.name, ()):
                score = max(score, _fuzzy_score(norm_target, normalize_entity_name(alias)))
            if score > best_score:
                best_score = score
                best_node = node
        if best_node is not None and best_score >= fuzzy_threshold:
            return best_node, round(best_score, 3), "fuzzy"

    if free_text:
        lower_text = free_text.lower()
        for node in nodes:
            if node.name.lower() in lower_text:
                return node, 0.9, "text_name"
            if node.hub_code and re.search(rf"\b{re.escape(node.hub_code.lower())}\b", lower_text):
                return node, 0.9, "text_hub_code"
        for node in nodes:
            for alias in NODE_ALIASES.get(node.name, ()):
                if len(alias) >= 4 and re.search(rf"\b{re.escape(alias)}\b", lower_text):
                    return node, 0.85, "text_alias"

    return None, 0.0, None


def _match_company(
    companies: list[Company],
    *,
    ticker: str | None,
    company_name: str | None,
    free_text: str | None,
    fuzzy_threshold: float,
) -> tuple[Company | None, float, str | None]:
    if ticker:
        target_ticker = ticker.strip().upper()
        for company in companies:
            if company.ticker and company.ticker.upper() == target_ticker:
                return company, 1.0, "ticker"

    if company_name:
        raw_target = company_name.strip().lower()
        norm_target = normalize_entity_name(company_name)

        for company in companies:
            if company.name.lower() == raw_target:
                return company, 1.0, "exact_name"

        for company in companies:
            if normalize_entity_name(company.name) == norm_target and norm_target:
                return company, 0.96, "normalized_name"
            aliases = COMPANY_ALIASES.get(company.name, ())
            if raw_target in aliases or norm_target in {normalize_entity_name(a) for a in aliases}:
                return company, 0.93, "alias"

        best_company: Company | None = None
        best_score = 0.0
        for company in companies:
            score = _fuzzy_score(norm_target, normalize_entity_name(company.name))
            for alias in COMPANY_ALIASES.get(company.name, ()):
                score = max(score, _fuzzy_score(norm_target, normalize_entity_name(alias)))
            if score > best_score:
                best_score = score
                best_company = company
        if best_company is not None and best_score >= fuzzy_threshold:
            return best_company, round(best_score, 3), "fuzzy"

    if free_text:
        lower_text = free_text.lower()
        for company in companies:
            if company.name.lower() in lower_text:
                return company, 0.9, "text_name"
            if company.ticker and re.search(rf"\b{re.escape(company.ticker.lower())}\b", lower_text):
                return company, 0.88, "text_ticker"
        for company in companies:
            for alias in COMPANY_ALIASES.get(company.name, ()):
                if len(alias) >= 4 and re.search(rf"\b{re.escape(alias)}\b", lower_text):
                    return company, 0.82, "text_alias"

    return None, 0.0, None


async def resolve_entities_with_confidence(
    session: AsyncSession,
    *,
    logistics_node_name: str | None = None,
    hub_code: str | None = None,
    company_name: str | None = None,
    ticker: str | None = None,
    free_text: str | None = None,
    fuzzy_threshold: float = 0.80,
) -> ResolutionResult:
    """Resolve incoming disruption references to database LogisticsNode and Company rows."""
    nodes = list((await session.execute(select(LogisticsNode))).scalars().all())
    companies = list((await session.execute(select(Company))).scalars().all())

    node, node_conf, node_method = _match_node(
        nodes,
        hub_code=hub_code,
        logistics_node_name=logistics_node_name,
        free_text=free_text,
        fuzzy_threshold=fuzzy_threshold,
    )
    company, comp_conf, comp_method = _match_company(
        companies,
        ticker=ticker,
        company_name=company_name,
        free_text=free_text,
        fuzzy_threshold=fuzzy_threshold,
    )

    return ResolutionResult(
        node=node,
        company=company,
        node_confidence=node_conf,
        company_confidence=comp_conf,
        node_match_method=node_method,
        company_match_method=comp_method,
    )
