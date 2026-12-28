"""Abstract interface for interchangeable mock and reverse-api-engineer connectors."""

from abc import ABC, abstractmethod

from app.schemas import RawDisruptionPayload


class BaseConnector(ABC):
    """Protocol/ABC implemented by every ingestion connector adapter.

    Generated typed clients produced by ``reverse-api-engineer`` live alongside
    adapters in ``app/connectors/``. Each adapter wraps a generated client and
    maps portal-specific responses into normalized ``RawDisruptionPayload`` items.
    """

    source_name: str
    connector_name: str

    @abstractmethod
    async def fetch_events(self) -> list[RawDisruptionPayload]:
        """Fetch raw candidate events from the upstream source."""
        raise NotImplementedError
