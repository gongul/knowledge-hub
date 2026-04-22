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

from constants import HASH_CACHE_MAX_SIZE, HASH_CACHE_TTL_SECONDS
from exceptions import ChunkingError, EmbeddingError, FetchError, StorageError, TaggingError
from fetchers.base import BaseFetcher
from models import Document, IngestionLog
from schemas import ChunkData, EmbeddedChunk, NormalizedDocument, TagResult
from utils.batch_log_writer import BatchLogWriter
from utils.log_sanitizer import sanitize_error_message

logger = logging.getLogger(__name__)


class HashCache:
    """doc_id → content_hash 인메모리 캐시.

    단일 asyncio worker 환경에서 DB round-trip을 줄인다.

    Note:
        ttl 파라미터는 향후 확장을 위해 예비되었으며, 현재는 사용되지 않습니다.
    """

    def __init__(
        self,
        max_size: int = HASH_CACHE_MAX_SIZE,
        ttl: int = HASH_CACHE_TTL_SECONDS,
    ) -> None:
        """캐시 초기화.

        Args:
            max_size: 캐시 최대 크기 (기본값: 10,000)
            ttl: 항목 만료 시간(초), 현재 미구현 (향후 확장용)
        """
        self._store: dict[str, str | None] = {}
        self._max_size = max_size
        self._lock = asyncio.Lock()

    async def get(self, doc_id: str) -> str | None:
        """캐시에서 hash 조회. 없으면 None."""
        async with self._lock:
            return self._store.get(doc_id, None)

    async def set(self, doc_id: str, content_hash: str | None) -> None:
        """캐시에 hash 저장. max_size 초과 시 가장 오래된 항목 20% 제거."""
        async with self._lock:
            # Evict before adding if at capacity
            if len(self._store) >= self._max_size:
                evict = max(1, self._max_size // 5)  # Always evict at least 1
                for _ in range(evict):
                    try:
                        self._store.pop(next(iter(self._store)))
                    except StopIteration:
                        break
            self._store[doc_id] = content_hash

    async def invalidate(self, doc_id: str) -> None:
        """doc_id 캐시 무효화."""
        async with self._lock:
            self._store.pop(doc_id, None)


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
        log_writer: "BatchLogWriter | None" = None,
    ) -> None:
        self._chunk_fn = chunk_fn
        self._embed_fn = embed_fn
        self._tag_fn = tag_fn
        self._store_fn = store_fn
        self._session_factory = session_factory
        self._log_writer = log_writer
        self._hash_cache = HashCache()

    async def run(self, fetcher: BaseFetcher, event: dict) -> PipelineResult:
        started_at = time.monotonic()
        doc_id = event.get("doc_id", "unknown")
        # CQ-04: initialize as error state so it's never None
        result = PipelineResult(doc_id=doc_id, status="error")

        try:
            async with self._session_factory() as db:
                try:
                    doc = await fetcher.fetch(event)
                except Exception as exc:
                    raise FetchError(f"Failed to fetch document: {exc}", doc_id=doc_id) from exc

                doc_id = doc.doc_id
                result = PipelineResult(doc_id=doc_id, status="error")

                existing_hash = await self._hash_cache.get(doc.doc_id)
                if existing_hash is None:
                    existing_hash = await db.scalar(
                        select(Document.content_hash).where(Document.doc_id == doc.doc_id)
                    )
                    await self._hash_cache.set(doc.doc_id, existing_hash)

                if existing_hash is not None:
                    new_hash = hashlib.sha256(doc.content_markdown.encode()).hexdigest()
                    if existing_hash == new_hash:
                        result = PipelineResult(doc_id=doc_id, status="skipped")
                        return result

                try:
                    chunks = self._chunk_fn(doc)
                except Exception as exc:
                    raise ChunkingError(f"Failed to chunk document: {exc}") from exc

                # OPT-04: return_exceptions=True so tag failure doesn't kill embed
                embed_result, tag_result = await asyncio.gather(
                    self._embed_fn(chunks),
                    self._tag_fn(doc),
                    return_exceptions=True,
                )

                if isinstance(embed_result, BaseException):
                    raise EmbeddingError(f"Failed to generate embeddings: {embed_result}") from embed_result

                tags: TagResult = (
                    tag_result if not isinstance(tag_result, BaseException)
                    else TagResult(tags=[], category=None)
                )
                if isinstance(tag_result, BaseException):
                    if isinstance(tag_result, TaggingError):
                        logger.warning("Tagging failed, using empty tags: %s", tag_result)
                    else:
                        logger.warning("Tag failed with unexpected error, using empty tags: %s", tag_result)

                try:
                    await self._store_fn(doc, embed_result, tags, db)
                except Exception as exc:
                    raise StorageError(f"Failed to store document: {exc}") from exc

                new_hash = hashlib.sha256(doc.content_markdown.encode()).hexdigest()
                await self._hash_cache.set(doc.doc_id, new_hash)

                result = PipelineResult(
                    doc_id=doc_id,
                    status="processed",
                    chunk_count=len(embed_result),
                )

        except (FetchError, ChunkingError, EmbeddingError, StorageError) as exc:
            safe_msg = sanitize_error_message(exc)
            logger.error("Pipeline error for doc_id=%s: %s", doc_id, safe_msg)
            result = PipelineResult(doc_id=doc_id, status="error", error=safe_msg)

        finally:
            elapsed_ms = int((time.monotonic() - started_at) * 1000)
            # DE-02: independent session for IngestionLog
            try:
                if self._log_writer is not None:
                    await self._log_writer.add_log(
                        doc_id=doc_id,
                        event_type=event.get("event_type", "unknown"),
                        source_event=event,
                        processing_ms=elapsed_ms,
                        status=result.status,
                        error=result.error,
                    )
                else:
                    async with self._session_factory() as log_db:
                        async with log_db.begin():
                            log_db.add(
                                IngestionLog(
                                    doc_id=doc_id,
                                    event_type=event.get("event_type", "unknown"),
                                    source_event=event,
                                    processing_ms=elapsed_ms,
                                    status=result.status,
                                    error=result.error,
                                )
                            )
            except Exception:
                logger.exception("Failed to write IngestionLog for doc_id=%s", doc_id)

        return result
