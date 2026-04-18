# ingestion/store.py
from __future__ import annotations

import hashlib
from datetime import datetime, timezone

from sqlalchemy import delete, insert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from models import Chunk, Document
from schemas import EmbeddedChunk, NormalizedDocument, TagResult


async def upsert(
    doc: NormalizedDocument,
    chunks: list[EmbeddedChunk],
    tags: TagResult,
    db: AsyncSession,
) -> None:
    content_hash = hashlib.sha256(doc.content_markdown.encode()).hexdigest()
    now = datetime.now(timezone.utc).replace(tzinfo=None)  # CQ-02

    async with db.begin():
        # 1. Delete old chunks (FK cascade)
        await db.execute(delete(Chunk).where(Chunk.doc_id == doc.doc_id))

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

        # 3. Bulk INSERT chunks
        if chunks:
            await db.execute(
                insert(Chunk),
                [
                    {
                        "id": c.id,
                        "doc_id": c.doc_id,
                        "chunk_index": c.chunk_index,
                        "text": c.text,
                        "heading_context": c.heading_context,  # DE-07
                        "embedding": c.vector,
                        "token_count": c.token_count,           # DE-07
                    }
                    for c in chunks
                ],
            )
