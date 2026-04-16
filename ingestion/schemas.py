from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime


@dataclass(frozen=True)
class NormalizedDocument:
    doc_id: str           # "notion_abc123" | "github_issue_456"
    source: str           # "notion" | "github"
    source_url: str
    title: str
    content_markdown: str
    author: str | None
    created_at: datetime
    updated_at: datetime
    extra_metadata: dict = field(default_factory=dict)


@dataclass(frozen=True)
class ChunkData:
    """임베딩 전 순수 텍스트 청크 (chunker 출력)."""
    id: str               # UUID
    doc_id: str
    chunk_index: int
    text: str
    token_count: int | None = None       # tiktoken으로 계산한 토큰 수 (DE-07)
    heading_context: str | None = None   # 상위 헤딩 컨텍스트 (DE-07)


@dataclass(frozen=True)
class EmbeddedChunk:
    """임베딩 완료된 청크 (embedder 출력). vector는 항상 존재."""
    id: str
    doc_id: str
    chunk_index: int
    text: str
    vector: list[float]   # 항상 1536차원
    content_hash: str     # sha256 hex of text
    token_count: int | None = None
    heading_context: str | None = None


@dataclass(frozen=True)
class TagResult:
    tags: list[str]       # 키워드 최대 5개
    category: str | None
