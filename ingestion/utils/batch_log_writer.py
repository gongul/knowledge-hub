# ingestion/utils/batch_log_writer.py
"""배치 로그 라이터: ingestion_logs를 일괄 INSERT로 성능 개선."""
from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

logger = logging.getLogger(__name__)


class BatchLogWriter:
    """ingestion_logs를 batch_size 또는 flush_interval마다 일괄 INSERT."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        batch_size: int = 100,
        flush_interval: float = 5.0,
    ) -> None:
        self._session_factory = session_factory
        self._batch_size = batch_size
        self._flush_interval = flush_interval
        self._batch: list[dict[str, Any]] = []
        self._last_flush = time.monotonic()
        self._lock = asyncio.Lock()

    async def add_log(
        self,
        *,
        doc_id: str,
        event_type: str,
        source_event: dict,
        processing_ms: int,
        status: str,
        error: str | None = None,
    ) -> None:
        """로그 항목을 배치에 추가. 필요 시 자동 flush."""
        async with self._lock:
            self._batch.append({
                "doc_id": doc_id,
                "event_type": event_type,
                "source_event": source_event,
                "processing_ms": processing_ms,
                "status": status,
                "error": error,
            })

            should_flush = (
                len(self._batch) >= self._batch_size
                or (time.monotonic() - self._last_flush) >= self._flush_interval
            )

            if should_flush:
                await self._flush()

    async def force_flush(self) -> None:
        """남아있는 배치를 즉시 flush."""
        async with self._lock:
            await self._flush()

    async def _flush(self) -> None:
        """배치를 DB에 INSERT. _lock 보유 상태에서 호출."""
        if not self._batch:
            return

        batch = self._batch.copy()
        self._batch.clear()
        self._last_flush = time.monotonic()

        try:
            from models import IngestionLog
            async with self._session_factory() as db:
                async with db.begin():
                    await db.execute(insert(IngestionLog), batch)
            logger.debug("BatchLogWriter flushed %d logs", len(batch))
        except Exception:
            logger.exception("BatchLogWriter flush failed, %d logs lost", len(batch))
