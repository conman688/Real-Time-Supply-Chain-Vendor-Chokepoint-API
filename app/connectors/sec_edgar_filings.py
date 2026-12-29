"""Zero-key SEC EDGAR submissions connector implementing BaseConnector."""

from __future__ import annotations

import asyncio
from datetime import date, datetime, timezone
import re
import time
from typing import Any

import httpx

from app.config import Settings, get_settings
from app.connectors.base import BaseConnector
from app.schemas import RawDisruptionPayload, SeverityLevel

DEFAULT_SEC_CIKS: dict[str, str] = {
    "NVDA": "0001045810",
    "AAPL": "0000320193",
    "TSLA": "0001318605",
}

SEC_SUBMISSIONS_URL_TEMPLATE = "https://data.sec.gov/submissions/CIK{cik}.json"
SEC_ARCHIVES_URL_TEMPLATE = (
    "https://www.sec.gov/Archives/edgar/data/{cik_int}/{accession_nodashes}/{primary_document}"
)
SEC_ARCHIVES_DIR_URL_TEMPLATE = (
    "https://www.sec.gov/Archives/edgar/data/{cik_int}/{accession_nodashes}/"
)

TARGET_SEC_FORMS: frozenset[str] = frozenset({"8-K", "10-K", "10-Q"})
HIGH_SEVERITY_8K_ITEMS: frozenset[str] = frozenset({"1.02", "2.05", "4.02"})
MEDIUM_SEVERITY_8K_ITEMS: frozenset[str] = frozenset({"1.01", "2.06", "8.01"})

SUPPLY_CHAIN_KEYWORDS: tuple[str, ...] = (
    "supply chain",
    "shortage",
    "disruption",
    "outage",
    "tariff",
    "embargo",
    "export control",
    "sanction",
    "force majeure",
    "recall",
    "halt",
    "foundry",
    "port congestion",
    "natural disaster",
)

_ITEM_CODE_RE = re.compile(r"(?<![\d.])\d+\.\d{2}(?![\d.])")
_ITEM_ONLY_STRING_RE = re.compile(
    r"^(?:item\s*)?\d+\.\d{2}(?:[\s,;]+(?:item\s*)?\d+\.\d{2})*$",
    re.IGNORECASE,
)


class _SyncTransportAdapter(httpx.AsyncBaseTransport):
    """Adapts a pure synchronous httpx.BaseTransport for httpx.AsyncClient."""

    def __init__(self, transport: httpx.BaseTransport) -> None:
        self._transport = transport

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        response = self._transport.handle_request(request)
        if not isinstance(response.stream, httpx.AsyncByteStream):
            try:
                content = response.read()
            finally:
                response.close()
            return httpx.Response(
                status_code=response.status_code,
                headers=response.headers,
                content=content,
                extensions=response.extensions,
            )
        return response

    async def aclose(self) -> None:
        self._transport.close()


def _normalize_cik(raw_cik: str) -> str:
    """Validate and zero-pad an SEC CIK string (with optional 'CIK' prefix) to 10 digits."""
    if raw_cik is None:
        raise ValueError("SEC CIK cannot be None.")
    cleaned = str(raw_cik).strip()
    if cleaned.upper().startswith("CIK"):
        cleaned = cleaned[3:].strip()
    if not cleaned or not cleaned.isdigit() or len(cleaned) > 10:
        raise ValueError(f"Invalid SEC CIK: {raw_cik!r}")
    return cleaned.zfill(10)


def _as_sequence(value: Any) -> list[Any]:
    if isinstance(value, (list, tuple)):
        return list(value)
    return []


def _col_at(column: list[Any], index: int) -> Any:
    if index < len(column):
        return column[index]
    return None


def _normalize_items(raw_items: Any) -> tuple[list[str], str]:
    """Normalize SEC columnar 'items' entries into token list and searchable text."""
    if raw_items is None:
        return [], ""

    tokens: list[str] = []
    text_parts: list[str] = []

    def _add_token(token: str) -> None:
        if token and token not in tokens:
            tokens.append(token)

    def _extract_from_fragment(fragment: str) -> None:
        stripped = fragment.strip()
        if not stripped:
            return
        text_parts.append(stripped)
        codes = _ITEM_CODE_RE.findall(stripped)
        if codes and _ITEM_ONLY_STRING_RE.match(stripped):
            for code in codes:
                _add_token(code)
            return
        if codes:
            for code in codes:
                _add_token(code)
            return
        _add_token(stripped)

    if isinstance(raw_items, str):
        stripped_full = raw_items.strip()
        if not stripped_full:
            return [], ""
        if _ITEM_ONLY_STRING_RE.match(stripped_full):
            for code in _ITEM_CODE_RE.findall(stripped_full):
                _add_token(code)
            return tokens, stripped_full
        for part in re.split(r"[,;]+", stripped_full):
            _extract_from_fragment(part)
        return tokens, stripped_full

    if isinstance(raw_items, (list, tuple)):
        for element in raw_items:
            if element is None:
                continue
            element_str = str(element).strip()
            if not element_str:
                continue
            if _ITEM_ONLY_STRING_RE.match(element_str):
                text_parts.append(element_str)
                for code in _ITEM_CODE_RE.findall(element_str):
                    _add_token(code)
            else:
                for part in re.split(r"[,;]+", element_str):
                    _extract_from_fragment(part)
        return tokens, " ".join(text_parts)

    fallback = str(raw_items).strip()
    if not fallback:
        return [], ""
    _extract_from_fragment(fallback)
    return tokens, fallback


def _classify_filing_severity(
    form: str,
    item_tokens: list[str],
    items_text: str,
    primary_doc_description: str,
) -> tuple[SeverityLevel, list[str]]:
    """Map SEC form + items/description to severity and matched keywords."""
    if form == "8-K":
        item_set = set(item_tokens)
        if item_set & HIGH_SEVERITY_8K_ITEMS:
            return "high", []
        if item_set & MEDIUM_SEVERITY_8K_ITEMS:
            return "medium", []
        return "low", []

    # 10-K / 10-Q: default "low", escalate to "medium" on supply-chain keywords; never "high".
    searchable = f"{primary_doc_description} {items_text}".lower()
    matched = [kw for kw in SUPPLY_CHAIN_KEYWORDS if kw in searchable]
    if matched:
        return "medium", matched
    return "low", []


def _parse_filing_date(raw_date: Any) -> datetime:
    """Parse SEC 'YYYY-MM-DD' filingDate into a timezone-aware UTC datetime."""
    if isinstance(raw_date, str):
        text = raw_date.strip()
        if text:
            try:
                parsed_date = date.fromisoformat(text)
                return datetime(
                    parsed_date.year,
                    parsed_date.month,
                    parsed_date.day,
                    0,
                    0,
                    0,
                    tzinfo=timezone.utc,
                )
            except ValueError:
                pass
            try:
                parsed_dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
                if parsed_dt.tzinfo is None:
                    return parsed_dt.replace(tzinfo=timezone.utc)
                return parsed_dt.astimezone(timezone.utc)
            except ValueError:
                pass
    return datetime.now(timezone.utc)


def _build_filing_url(
    cik_padded: str,
    accession_number: str,
    primary_document: str | None,
) -> str:
    """Build direct SEC EDGAR Archives filing URL with safe directory fallback."""
    cik_int = int(cik_padded)
    accession_nodashes = accession_number.replace("-", "").strip()
    doc = (primary_document or "").strip().lstrip("/")
    if doc:
        return SEC_ARCHIVES_URL_TEMPLATE.format(
            cik_int=cik_int,
            accession_nodashes=accession_nodashes,
            primary_document=doc,
        )
    return SEC_ARCHIVES_DIR_URL_TEMPLATE.format(
        cik_int=cik_int,
        accession_nodashes=accession_nodashes,
    )


def _parse_recent_filings(
    ticker: str,
    cik_padded: str,
    submissions_payload: dict[str, Any],
    *,
    max_filings: int,
    source_name: str,
) -> list[RawDisruptionPayload]:
    """Parse SEC EDGAR columnar filings.recent payload into normalized payloads."""
    cap = max(0, max_filings)
    if cap == 0:
        return []

    filings = submissions_payload.get("filings")
    if not isinstance(filings, dict):
        return []
    recent = filings.get("recent")
    if not isinstance(recent, dict):
        return []

    accession_numbers = _as_sequence(recent.get("accessionNumber"))
    filing_dates = _as_sequence(recent.get("filingDate"))
    acceptance_dts = _as_sequence(recent.get("acceptanceDateTime"))
    forms = _as_sequence(recent.get("form"))
    items_col = _as_sequence(recent.get("items"))
    primary_docs = _as_sequence(recent.get("primaryDocument"))
    primary_descs = _as_sequence(recent.get("primaryDocDescription"))

    row_count = max(len(accession_numbers), len(forms))
    if row_count == 0:
        return []

    raw_company_name = submissions_payload.get("name")
    company_name = (
        raw_company_name.strip()
        if isinstance(raw_company_name, str) and raw_company_name.strip()
        else None
    )

    events: list[RawDisruptionPayload] = []
    for idx in range(row_count):
        raw_form = _col_at(forms, idx)
        form_norm = str(raw_form).strip().upper() if raw_form is not None else ""
        if form_norm not in TARGET_SEC_FORMS:
            continue

        raw_accession = _col_at(accession_numbers, idx)
        accession_number = str(raw_accession).strip() if raw_accession is not None else ""
        if not accession_number or not accession_number.replace("-", ""):
            continue

        raw_filing_date = _col_at(filing_dates, idx)
        filing_date_str = (
            str(raw_filing_date).strip()
            if raw_filing_date is not None and str(raw_filing_date).strip()
            else None
        )
        raw_acceptance_dt = _col_at(acceptance_dts, idx)
        acceptance_dt_str = (
            str(raw_acceptance_dt).strip()
            if raw_acceptance_dt is not None and str(raw_acceptance_dt).strip()
            else None
        )

        raw_primary_doc = _col_at(primary_docs, idx)
        primary_doc_str = (
            str(raw_primary_doc).strip()
            if raw_primary_doc is not None and str(raw_primary_doc).strip()
            else None
        )

        raw_primary_desc = _col_at(primary_descs, idx)
        primary_doc_desc = (
            str(raw_primary_desc).strip()
            if raw_primary_desc is not None and str(raw_primary_desc).strip()
            else ""
        )

        item_tokens, items_text = _normalize_items(_col_at(items_col, idx))
        severity, matched_keywords = _classify_filing_severity(
            form_norm,
            item_tokens,
            items_text,
            primary_doc_desc,
        )
        filing_url = _build_filing_url(cik_padded, accession_number, primary_doc_str)

        summary_parts = [f"{ticker} SEC Form {form_norm}"]
        if item_tokens:
            summary_parts.append(f"(Items: {', '.join(item_tokens)})")
        summary_head = " ".join(summary_parts)
        if primary_doc_desc and primary_doc_desc.upper() not in {form_norm, f"FORM {form_norm}"}:
            summary = f"{summary_head}: {primary_doc_desc} [{filing_url}]"
        else:
            summary = f"{summary_head} [{filing_url}]"

        event_type = f"sec_{form_norm.lower().replace('-', '')}_filing"[:80]

        events.append(
            RawDisruptionPayload(
                source=source_name,
                external_event_id=accession_number[:160],
                event_type=event_type,
                summary=summary,
                severity=severity,
                company_name=company_name,
                ticker=ticker,
                country="US",
                detected_at=_parse_filing_date(acceptance_dt_str or filing_date_str),
                # Omit "dwell_days" and "unplanned_outage" so classify_anomaly_severity
                # preserves SEC severity verbatim.
                metrics={
                    "cik": cik_padded,
                    "form": form_norm,
                    "items": item_tokens,
                    "matched_keywords": matched_keywords,
                },
                raw_payload={
                    "cik": cik_padded,
                    "ticker": ticker,
                    "company_name": company_name,
                    "form": form_norm,
                    "items": item_tokens,
                    "filing_date": filing_date_str,
                    "accession_number": accession_number,
                    "primary_document": primary_doc_str,
                    "primary_doc_description": primary_doc_desc,
                    "filing_url": filing_url,
                    "source_url": filing_url,
                    "matched_keywords": matched_keywords,
                },
            )
        )

        if len(events) >= cap:
            break

    return events


class SECEdgarFilingsConnector(BaseConnector):
    """Fetches recent 8-K, 10-K, and 10-Q filings from SEC EDGAR submissions JSON."""

    source_name = "sec_edgar_filings"
    connector_name = "SECEdgarFilingsConnector"

    def __init__(
        self,
        ciks: dict[str, str] | None = None,
        *,
        client: httpx.AsyncClient | None = None,
        transport: httpx.AsyncBaseTransport | httpx.BaseTransport | None = None,
        settings: Settings | None = None,
        min_request_interval_seconds: float = 0.11,
    ) -> None:
        if ciks is not None:
            raw_ciks = ciks
        elif settings is not None and settings.sec_use_extended_watchlist:
            from app.services.watchlist_catalog import EXTENDED_SEC_CIKS

            raw_ciks = EXTENDED_SEC_CIKS
        else:
            raw_ciks = DEFAULT_SEC_CIKS
        self._ciks: dict[str, str] = {}
        for ticker, cik in raw_ciks.items():
            ticker_norm = str(ticker).strip().upper()
            if not ticker_norm:
                raise ValueError("Ticker symbol cannot be empty.")
            self._ciks[ticker_norm] = _normalize_cik(cik)

        self._client = client
        self._settings = settings
        self._min_request_interval_seconds = max(0.0, float(min_request_interval_seconds))
        self._last_request_at: float | None = None

        self._transport: httpx.AsyncBaseTransport | None
        if transport is None:
            self._transport = None
        elif isinstance(transport, httpx.AsyncBaseTransport):
            self._transport = transport
        elif isinstance(transport, httpx.BaseTransport):
            self._transport = _SyncTransportAdapter(transport)
        else:
            raise TypeError(
                "transport must be an httpx.AsyncBaseTransport or httpx.BaseTransport instance"
            )

    async def _respect_rate_limit(self) -> None:
        if self._min_request_interval_seconds <= 0 or self._last_request_at is None:
            return
        elapsed = time.monotonic() - self._last_request_at
        remaining = self._min_request_interval_seconds - elapsed
        if remaining > 0:
            await asyncio.sleep(remaining)

    async def _fetch_all(
        self,
        client: httpx.AsyncClient,
        cfg: Settings,
    ) -> list[RawDisruptionPayload]:
        headers = {
            "User-Agent": cfg.sec_user_agent,
            "Accept": "application/json",
        }
        all_events: list[RawDisruptionPayload] = []

        now_utc = datetime.now(timezone.utc)
        for ticker, cik_padded in self._ciks.items():
            await self._respect_rate_limit()
            url = SEC_SUBMISSIONS_URL_TEMPLATE.format(cik=cik_padded)
            try:
                response = await client.get(url, headers=headers)
            finally:
                self._last_request_at = time.monotonic()
            response.raise_for_status()

            payload = response.json()
            if not isinstance(payload, dict):
                raise ValueError(
                    f"Expected JSON object from SEC EDGAR submissions for {ticker} ({cik_padded})."
                )

            parsed_events = _parse_recent_filings(
                ticker,
                cik_padded,
                payload,
                max_filings=cfg.sec_max_filings_per_ticker,
                source_name=self.source_name,
            )
            for ev in parsed_events:
                if not cfg.sec_include_low_severity and ev.severity == "low":
                    continue
                if cfg.sec_max_filing_age_days is not None:
                    age_days = (now_utc - ev.detected_at).days
                    if age_days > cfg.sec_max_filing_age_days:
                        continue
                all_events.append(ev)

        return all_events

    async def fetch_events(self) -> list[RawDisruptionPayload]:
        if not self._ciks:
            return []

        cfg = self._settings or get_settings()

        if self._client is not None:
            return await self._fetch_all(self._client, cfg)

        async with httpx.AsyncClient(
            transport=self._transport,
            timeout=cfg.http_timeout_seconds,
        ) as client:
            return await self._fetch_all(client, cfg)
