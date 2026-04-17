# ingestion/fetchers/base.py
from abc import ABC, abstractmethod

import httpx

from schemas import NormalizedDocument


class BaseFetcher(ABC):
    def __init__(self, client: httpx.AsyncClient) -> None:
        self._client = client

    @abstractmethod
    async def fetch(self, event_payload: dict) -> NormalizedDocument: ...
