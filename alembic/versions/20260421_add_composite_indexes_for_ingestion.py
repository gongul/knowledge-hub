"""add composite indexes for ingestion

Revision ID: perf04_composite_indexes
Revises: 2ee2dd664601
Create Date: 2026-04-21 23:25:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy import text as sa_text

# revision identifiers, used by Alembic.
revision: str = 'perf04_composite_indexes'
down_revision: Union[str, None] = '2ee2dd664601'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # 복합 인덱스 생성 (hot query path 최적화)

    # 먼저 일반 인덱스들 생성 (트랜잭션 내에서 안전)
    # source + status 조합 쿼리 (webhook 이벤트 필터링)
    op.create_index(
        "idx_documents_source_status",
        "documents",
        ["source", "status"]
    )

    # status + updated_at 조합 (최근 문서 조회)
    op.create_index(
        "idx_documents_status_updated_at",
        "documents",
        ["status", "updated_at"]
    )

    # Partial index는 별도로 실행 (CONCURRENTLY 사용 불가 - 테스트 환경에서는 일반 생성)
    # 운영 환경에서는 수동으로 CONCURRENTLY 실행 권장
    op.execute(
        "CREATE INDEX idx_documents_active_updated_at "
        "ON documents (updated_at) WHERE status = 'active'"
    )


def downgrade() -> None:
    # 인덱스 삭제 (순서 중요 - partial index 먼저)
    op.drop_index("idx_documents_active_updated_at", table_name="documents")
    op.drop_index("idx_documents_status_updated_at", table_name="documents")
    op.drop_index("idx_documents_source_status", table_name="documents")
