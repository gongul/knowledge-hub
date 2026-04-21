from sqlalchemy import (
    ARRAY,
    JSON,
    Column,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    func,
    text as sa_text,
)
from sqlalchemy.orm import DeclarativeBase
from pgvector.sqlalchemy import Vector

from config import get_settings

_settings = get_settings()
EMBEDDING_DIMENSION = _settings.embedding_dimension


class Base(DeclarativeBase):
    pass


class Document(Base):
    __tablename__ = "documents"

    doc_id = Column(String, primary_key=True)
    source = Column(String, nullable=False)
    source_url = Column(Text, nullable=False)
    title = Column(Text, nullable=False)
    author = Column(String, nullable=True)
    tags = Column(ARRAY(String), default=lambda: [])
    category = Column(String, nullable=True)
    content_hash = Column(String(64), nullable=False)
    content_markdown = Column(Text, nullable=False)
    status = Column(String, default="active")
    created_at = Column(DateTime, nullable=False)
    updated_at = Column(DateTime, nullable=False)
    indexed_at = Column(DateTime, server_default=func.now())
    chunk_count = Column(Integer, default=0)
    metadata_ = Column("metadata", JSON, default=lambda: {})

    __table_args__ = (
        # 기존 인덱스 (유지)
        Index("idx_documents_source", "source"),
        Index("idx_documents_status", "status"),
        Index("idx_documents_updated", sa_text("updated_at DESC")),
        Index("idx_documents_tags", "tags", postgresql_using="gin"),
        # 신규 복합 인덱스 (hot query path)
        Index("idx_documents_source_status", "source", "status"),
        Index("idx_documents_status_updated_at", "status", "updated_at"),
        # Partial index: active 문서만
        Index(
            "idx_documents_active_updated_at",
            "updated_at",
            postgresql_where=sa_text("status = 'active'"),
        ),
    )


class Chunk(Base):
    __tablename__ = "chunks"

    id = Column(String, primary_key=True)
    doc_id = Column(String, ForeignKey("documents.doc_id", ondelete="CASCADE"), nullable=False, index=True)
    chunk_index = Column(Integer, nullable=False)
    text = Column(Text, nullable=False)
    heading_context = Column(String, nullable=True)
    embedding = Column(Vector(EMBEDDING_DIMENSION))
    token_count = Column(Integer, nullable=True)
    content_hash = Column(String(64), nullable=True)  # sha256 hex of text
    created_at = Column(DateTime, server_default=func.now())

    __table_args__ = (Index("idx_chunks_doc_id", "doc_id"),)


class IngestionLog(Base):
    __tablename__ = "ingestion_logs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    doc_id = Column(String, nullable=True)
    event_type = Column(String, nullable=False)
    source_event = Column(JSON, nullable=False)
    processing_ms = Column(Integer, nullable=True)
    status = Column(String, default="success")
    error = Column(Text, nullable=True)
    created_at = Column(DateTime, server_default=func.now())
