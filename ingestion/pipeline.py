# ingestion/pipeline.py
from __future__ import annotations

import asyncio
import hashlib
import logging
import time
from dataclasses import dataclass
from typing import Literal, Protocol

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from fetchers.base import BaseFetcher
from models import Document, IngestionLog
from schemas import ChunkData, EmbeddedChunk, NormalizedDocument, TagResult
from utils.log_sanitizer import sanitize_error_message

logger = logging.getLogger(__name__)


class ChunkFn(Protocol):
    def __call__(self, doc: NormalizedDocument, max_tokens: int = 1000, overlap: float = 0.2) -> list[ChunkData]: ...


class EmbedFn(Protocol):
    async def __call__(self, chunks: list[ChunkData]) -> list[EmbeddedChunk]: ...


class TagFn(Protocol):
    async def __call__(self, doc: NormalizedDocument) -> TagResult: ...


class StoreFn(Protocol):
    async def __call__(self, doc: NormalizedDocument, chunks: list[EmbeddedChunk], tags: TagResult, db: AsyncSession) -> None: ...


@dataclass(frozen=True)
class PipelineResult:
    doc_id: str
    status: Literal["processed", "skipped", "error"]
    chunk_count: int = 0
    error: str | None = None


class Pipeline:
    def __init__(
        self,
        chunk_fn: ChunkFn,
        embed_fn: EmbedFn,
        tag_fn: TagFn,
        store_fn: StoreFn,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._chunk_fn = chunk_fn
        self._embed_fn = embed_fn
        self._tag_fn = tag_fn
        self._store_fn = store_fn
        self._session_factory = session_factory

    async def run(self, fetcher: BaseFetcher, event: dict) -> PipelineResult:
        started_at = time.monotonic()
        doc_id = event.get("doc_id", "unknown")
        # CQ-04: initialize as error state so it's never None
        result = PipelineResult(doc_id=doc_id, status="error")

        try:
            async with self._session_factory() as db:
                doc = await fetcher.fetch(event)
                doc_id = doc.doc_id
                result = PipelineResult(doc_id=doc_id, status="error")

                existing_hash: str | None = await db.scalar(
                    select(Document.content_hash).where(Document.doc_id == doc.doc_id)
                )

                if existing_hash is not None:
                    new_hash = hashlib.sha256(doc.content_markdown.encode()).hexdigest()
                    if existing_hash == new_hash:
                        result = PipelineResult(doc_id=doc_id, status="skipped")
                        return result

                chunks = self._chunk_fn(doc)

                # OPT-04: return_exceptions=True so tag failure doesn't kill embed
                embed_result, tag_result = await asyncio.gather(
                    self._embed_fn(chunks),
                    self._tag_fn(doc),
                    return_exceptions=True,
                )

                if isinstance(embed_result, BaseException):
                    raise embed_result

                tags: TagResult = (
                    tag_result if not isinstance(tag_result, BaseException)
                    else TagResult(tags=[], category=None)
                )
                if isinstance(tag_result, BaseException):
                    logger.warning("Tag failed, using empty tags: %s", tag_result)

                await self._store_fn(doc, embed_result, tags, db)

                result = PipelineResult(
                    doc_id=doc_id,
                    status="processed",
                    chunk_count=len(embed_result),
                )

        except Exception as exc:
            safe_msg = sanitize_error_message(exc)
            logger.error("Pipeline error for doc_id=%s: %s", doc_id, safe_msg)
            result = PipelineResult(doc_id=doc_id, status="error", error=safe_msg)

        finally:
            elapsed_ms = int((time.monotonic() - started_at) * 1000)
            # DE-02: independent session for IngestionLog
            try:
                async with self._session_factory() as log_db:
                    async with log_db.begin():
                        log_db.add(
                            IngestionLog(
                                doc_id=doc_id,
                                event_type=event.get("event_type", "unknown"),
                                source_event=event,
                                processing_ms=elapsed_ms,
                                status=result.status,  # DE-03: use result.status
                                error=result.error,
                            )
                        )
            except Exception:
                logger.exception("Failed to write IngestionLog for doc_id=%s", doc_id)

        return result
