"""Application configuration loaded from environment variables."""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings with self-contained SQLite fallback for local dev/tests."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "Real-Time Supply Chain & Vendor Chokepoint API"
    app_version: str = "0.1.0"

    # Defaults to local async SQLite when DATABASE_URL is not set.
    database_url: str = "sqlite+aiosqlite:///./chokepoint.db"

    # Header value required on all /v1/* endpoints via X-API-Key.
    api_key: str = "dev-chokepoint-key"

    # Keep live external connector polling disabled by default.
    live_ingestion_enabled: bool = False

    # Background polling settings (only active when LIVE_INGESTION_ENABLED=true).
    ingestion_poll_interval_seconds: float = 900.0
    scheduler_run_on_startup: bool = False

    # Populate NVDA, AAPL, TSLA sample supply chains when DB starts empty.
    auto_seed_mock_data: bool = True

    # Opt-in: expand the starter 3-ticker graph to all 18 tickers & 14 shared hubs on startup.
    seed_extended_watchlist: bool = False

    # Anomaly normalization thresholds used by live_ingestor.
    port_dwell_threshold_days: float = 3.5
    port_high_dwell_threshold_days: float = 4.0
    port_critical_dwell_threshold_days: float = 6.0

    # ERCOT Physical Responsive Capability (MW) reserve thresholds.
    ercot_prc_warning_mw: float = 3000.0
    ercot_prc_high_mw: float = 2300.0
    ercot_prc_critical_mw: float = 1500.0

    # U.S. port vessel queue warning threshold (The Dwell public API).
    port_queue_warning_vessels: int = 5

    # Taiwan Port of Kaohsiung (TIPC) live queue warning thresholds.
    kaohsiung_anchorage_warning_vessels: int = 35
    kaohsiung_arrival_warning_vessels: int = 80

    # Opt-in outbound alert webhook (Discord, Slack, or generic JSON).
    # Unset/empty by default so ingestion and tests never send external alerts.
    alert_webhook_url: str | None = None
    alert_webhook_format: str = "auto"  # auto | discord | slack | generic
    alert_min_severity: str = "high"

    # Comma-separated connector keys loaded by build_default_connectors().
    # Opt into external zero-key connectors explicitly (e.g. "mock_port_tracker,nws_weather_alerts,sec_edgar_filings").
    enabled_connectors: str = "mock_port_tracker"

    # Required descriptive User-Agent strings for official public APIs (NOAA/NWS & SEC EDGAR).
    http_user_agent: str = "SupplyChainChokepointAPI/0.1 (contact@example.com)"
    sec_user_agent: str = "SupplyChainChokepointAPI/0.1 (contact@example.com)"
    http_timeout_seconds: float = 15.0
    sec_max_filings_per_ticker: int = 10
    # Optional SEC signal-hygiene controls (defaults keep all filings for backward compatibility).
    sec_include_low_severity: bool = True
    sec_max_filing_age_days: int | None = None
    sec_use_extended_watchlist: bool = False


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached settings instance."""
    return Settings()
