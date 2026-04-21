from contextlib import asynccontextmanager
from typing import AsyncGenerator

from constants import DB_STATEMENT_TIMEOUT_MS
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from config import settings

engine = create_async_engine(
    settings.database_url,
    echo=False,
    pool_size=settings.db_pool_size,
    max_overflow=settings.db_max_overflow,
    pool_pre_ping=True,  # stale connection 감지
    pool_recycle=3600,  # 1시간마다 연결 재생성
    pool_timeout=30,  # 연결 대기 최대 30초
    connect_args={
        "server_settings": {
            "application_name": "ingestion_service",
            "statement_timeout": str(DB_STATEMENT_TIMEOUT_MS),  # 쿼리 30초 제한
            "idle_in_transaction_session_timeout": "60000",  # 트랜잭션 유휴 1분 제한
        },
    },
)

async_session_factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


@asynccontextmanager
async def get_session() -> AsyncGenerator[AsyncSession, None]:
    async with async_session_factory() as session:
        async with session.begin():
            yield session
