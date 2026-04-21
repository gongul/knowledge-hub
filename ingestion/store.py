# ingestion/store.py
from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import delete, insert, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from models import Chunk, Document
from schemas import EmbeddedChunk, NormalizedDocument, TagResult


def _compute_chunk_diff(
    existing: dict[str, str],   # {chunk_id: content_hash}
    new_chunks: list[Any],      # EmbeddedChunk 목록
) -> tuple[list, list, list]:
    """기존 청크와 새 청크를 비교하여 변경 사항 계산.

    Returns:
        (to_insert, to_update, to_delete) 튜플.
        to_delete는 chunk_id 문자열 목록.
    """
    new_by_id = {c.id: c for c in new_chunks}

    to_insert = [c for c in new_chunks if c.id not in existing]
    to_update = [
        c for c in new_chunks
        if c.id in existing and existing[c.id] != c.content_hash
    ]
    to_delete = [
        chunk_id for chunk_id in existing
        if chunk_id not in new_by_id
    ]

    return to_insert, to_update, to_delete


async def upsert(
    doc: NormalizedDocument,
    chunks: list[EmbeddedChunk],
    tags: TagResult,
    db: AsyncSession,
) -> None:
    import logging
    from sqlalchemy import select

    logger = logging.getLogger(__name__)

    content_hash = hashlib.sha256(doc.content_markdown.encode()).hexdigest()
    now = datetime.now(timezone.utc).replace(tzinfo=None)  # CQ-02

    async with db.begin():
        # 1. 기존 청크 조회 (id + content_hash만)
        existing_rows = await db.execute(
            select(Chunk.id, Chunk.content_hash).where(Chunk.doc_id == doc.doc_id)
        )
        existing = {row.id: (row.content_hash or "") for row in existing_rows}

        # 2. Document UPSERT
        stmt = (
            pg_insert(Document)
            .values(
                doc_id=doc.doc_id,
                source=doc.source,
                source_url=doc.source_url,
                title=doc.title,
                author=doc.author,
                tags=tags.tags,
                category=tags.category,
                content_hash=content_hash,
                content_markdown=doc.content_markdown,
                status="active",
                created_at=doc.created_at,
                updated_at=doc.updated_at,
                indexed_at=now,
                chunk_count=len(chunks),
                metadata_=doc.extra_metadata,
            )
            .on_conflict_do_update(
                index_elements=["doc_id"],
                set_={
                    "title": doc.title,
                    "author": doc.author,
                    "tags": tags.tags,
                    "category": tags.category,
                    "content_hash": content_hash,
                    "content_markdown": doc.content_markdown,
                    "updated_at": doc.updated_at,
                    "indexed_at": now,
                    "chunk_count": len(chunks),
                    "metadata": doc.extra_metadata,  # column name (not Python attr)
                },
            )
        )
        await db.execute(stmt)

        # 3. Chunk diff 계산
        to_insert, to_update, to_delete = _compute_chunk_diff(existing, chunks)

        # 4. 변경된 청크만 처리
        if to_delete:
            await db.execute(delete(Chunk).where(Chunk.id.in_(to_delete)))

        if to_insert:
            await db.execute(
                insert(Chunk).values([
                    {
                        "id": c.id,
                        "doc_id": c.doc_id,
                        "chunk_index": c.chunk_index,
                        "text": c.text,
                        "heading_context": c.heading_context,
                        "embedding": c.vector,
                        "token_count": c.token_count,
                        "content_hash": c.content_hash,
                    }
                    for c in to_insert
                ])
            )

        if to_update:
            for chunk in to_update:
                await db.execute(
                    update(Chunk)
                    .where(Chunk.id == chunk.id)
                    .values(
                        text=chunk.text,
                        heading_context=chunk.heading_context,
                        embedding=chunk.vector,
                        token_count=chunk.token_count,
                        content_hash=chunk.content_hash,
                    )
                )

        logger.debug(
            "Chunk diff: doc_id=%s insert=%d update=%d delete=%d",
            doc.doc_id, len(to_insert), len(to_update), len(to_delete),
        )
