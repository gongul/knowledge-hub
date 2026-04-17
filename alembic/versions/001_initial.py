# alembic/versions/001_initial.py
"""initial schema

Revision ID: 001
Revises:
Create Date: 2026-04-16
"""
from alembic import op

revision = "001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS vector")

    op.execute("""
        CREATE TABLE documents (
            doc_id VARCHAR PRIMARY KEY,
            source VARCHAR NOT NULL,
            source_url TEXT NOT NULL,
            title TEXT NOT NULL,
            author VARCHAR,
            tags VARCHAR[] DEFAULT '{}',
            category VARCHAR,
            content_hash VARCHAR(64) NOT NULL,
            content_markdown TEXT NOT NULL,
            status VARCHAR DEFAULT 'active',
            created_at TIMESTAMP NOT NULL,
            updated_at TIMESTAMP NOT NULL,
            indexed_at TIMESTAMP DEFAULT now(),
            chunk_count INTEGER DEFAULT 0,
            metadata JSON DEFAULT '{}'
        )
    """)
    op.execute("CREATE INDEX idx_documents_source ON documents(source)")
    op.execute("CREATE INDEX idx_documents_status ON documents(status)")
    op.execute("CREATE INDEX idx_documents_updated ON documents(updated_at DESC)")
    op.execute("CREATE INDEX idx_documents_tags ON documents USING gin(tags)")

    op.execute("""
        CREATE TABLE chunks (
            id VARCHAR PRIMARY KEY,
            doc_id VARCHAR NOT NULL REFERENCES documents(doc_id) ON DELETE CASCADE,
            chunk_index INTEGER NOT NULL,
            text TEXT NOT NULL,
            heading_context VARCHAR,
            embedding vector(1536),
            token_count INTEGER,
            created_at TIMESTAMP DEFAULT now(),
            text_tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('simple', text)) STORED
        )
    """)
    op.execute("CREATE INDEX idx_chunks_doc_id ON chunks(doc_id)")
    op.execute("""
        CREATE INDEX idx_chunks_embedding_hnsw ON chunks
        USING hnsw (embedding vector_cosine_ops)
        WITH (m = 16, ef_construction = 200)
    """)
    op.execute("CREATE INDEX idx_chunks_fts ON chunks USING GIN(text_tsv)")

    op.execute("""
        CREATE TABLE ingestion_logs (
            id SERIAL PRIMARY KEY,
            doc_id VARCHAR,
            event_type VARCHAR NOT NULL,
            source_event JSON NOT NULL,
            processing_ms INTEGER,
            status VARCHAR DEFAULT 'success',
            error TEXT,
            created_at TIMESTAMP DEFAULT now()
        )
    """)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS ingestion_logs")
    op.execute("DROP TABLE IF EXISTS chunks")
    op.execute("DROP TABLE IF EXISTS documents")
    op.execute("DROP EXTENSION IF EXISTS vector")
