# ingestion/embedder.py
from __future__ import annotations

import asyncio
import hashlib

from openai import AsyncOpenAI, RateLimitError
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from config import settings
from schemas import ChunkData, EmbeddedChunk

# CQ-03: Lazy initialization — no module-level AsyncOpenAI() call
_client: AsyncOpenAI | None = None

# Use config value if set, otherwise use default
try:
    EMBED_BATCH_SIZE: int = settings.embed_batch_size
except AttributeError:
    from constants import DEFAULT_EMBED_BATCH_SIZE

    EMBED_BATCH_SIZE = DEFAULT_EMBED_BATCH_SIZE


def _get_client() -> AsyncOpenAI:
    global _client
    if _client is None:
        _client = AsyncOpenAI(api_key=settings.openai_api_key)
    return _client


async def embed(chunks: list[ChunkData]) -> list[EmbeddedChunk]:
    if not chunks:
        return []
    batches = [chunks[i : i + EMBED_BATCH_SIZE] for i in range(0, len(chunks), EMBED_BATCH_SIZE)]
    results = await asyncio.gather(*[_embed_batch(b) for b in batches])
    return [chunk for batch_result in results for chunk in batch_result]


# OPT-02: Longer backoff for RateLimitError
@retry(
    retry=retry_if_exception_type(RateLimitError),
    stop=stop_after_attempt(5),
    wait=wait_exponential(multiplier=2, min=4, max=60),
)
async def _embed_batch(chunks: list[ChunkData]) -> list[EmbeddedChunk]:
    texts = [c.text for c in chunks]
    response = await _get_client().embeddings.create(
        model=settings.openai_embedding_model, input=texts
    )
    return [
        EmbeddedChunk(
            id=chunk.id,
            doc_id=chunk.doc_id,
            chunk_index=chunk.chunk_index,
            text=chunk.text,
            vector=data.embedding,
            content_hash=hashlib.sha256(chunk.text.encode()).hexdigest(),
            token_count=chunk.token_count,        # DE-07
            heading_context=chunk.heading_context,  # DE-07
        )
        for chunk, data in zip(chunks, response.data)
    ]
