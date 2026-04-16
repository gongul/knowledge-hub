---
name: knowledge-hub
description: |
  Knowledge Hub 프로젝트 개발 가이드. Notion 페이지와 GitHub 이슈를 Webhook으로 수집하고, 임베딩 기반 벡터 검색과 LLM을 결합하여 팀 내부 지식을 자연어로 질의응답하는 RAG 시스템을 구축한다.
  이 스킬은 다음 상황에서 반드시 사용한다:
  - Knowledge Hub의 컴포넌트(Webhook, Ingestion Worker, Query API, Web UI)를 구현할 때
  - Webhook 수신, 이벤트 큐, 청킹, 임베딩, 벡터 검색, Re-ranking, LLM 합성 등 RAG 파이프라인을 다룰 때
  - Notion API 연동, GitHub Webhook 처리, pgvector 설정 등 프로젝트 관련 인프라를 구성할 때
  - "연체 프로세스", "지식 검색", "RAG", "벡터 검색" 등 프로젝트 도메인 키워드가 언급될 때
  - 프로젝트의 테스트, 배포, 모니터링을 설정할 때
  사용자가 "webhook 만들어줘", "ingestion 작업해줘", "검색 로직 짜줘" 같이 프로젝트 일부만 언급해도 이 스킬을 참조하여 전체 맥락 안에서 작업한다.
---

# Knowledge Hub 개발 가이드

Notion·GitHub의 변경 이벤트를 실시간 수집하고, RAG(Retrieval-Augmented Generation) 파이프라인으로 팀 지식을 자연어 질의응답하는 시스템이다.

## 작업 시작 전 — 반드시 읽을 파일

작업하려는 컴포넌트에 따라 아래 참조 문서를 먼저 읽는다. 전체 아키텍처 맥락을 유지해야 개별 컴포넌트가 올바르게 맞물린다.

| 작업 영역 | 참조 파일 |
|-----------|----------|
| 전체 구조 파악 | `references/architecture.md` |
| webhook/ 서비스 | `references/ingestion.md` ("Webhook 수신" 섹션) |
| ingestion/ 서비스 | `references/ingestion.md` ("전처리 파이프라인" 섹션) |
| query/ 서비스 | `references/query-pipeline.md` |
| DB 스키마·마이그레이션 | `references/storage.md` |
| 설정·환경변수·배포 | `references/operations.md` |

---

## 프로젝트 디렉토리 구조

```
knowledge-hub/
├── docker-compose.yml
├── .env.example
├── pyproject.toml            # 루트: 개발 의존성(pytest, ruff, mypy)만
├── alembic/                  # DB 마이그레이션 (ingestion/models.py 참조)
│   └── versions/
│
├── webhook/                  # 독립 서비스 — Webhook 수신 (Port 8001)
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py
│   ├── config.py
│   ├── router.py
│   ├── validators.py
│   └── publishers.py
│
├── ingestion/                # 독립 서비스 — 수집·전처리 Worker
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py
│   ├── config.py
│   ├── models.py             # SQLAlchemy ORM (Document, Chunk, IngestionLog)
│   ├── database.py           # 비동기 DB 세션
│   ├── schemas.py            # Pydantic 스키마 (NormalizedDocument)
│   ├── worker.py
│   ├── fetchers/
│   │   ├── __init__.py
│   │   ├── base.py
│   │   ├── notion.py
│   │   └── github.py
│   ├── normalizer.py
│   ├── chunker.py
│   ├── embedder.py
│   └── tagger.py
│
├── query/                    # 독립 서비스 — 질의 처리 API (Port 8002)
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py
│   ├── config.py
│   ├── models.py             # SQLAlchemy ORM (Document, Chunk, QueryLog)
│   ├── database.py           # 비동기 DB 세션
│   ├── router.py
│   ├── retriever.py
│   ├── reranker.py
│   ├── synthesizer.py
│   ├── embedder.py
│   └── prompts/
│       ├── system.txt
│       └── query.txt
│
├── tests/
│   └── e2e/                      # 전체 파이프라인 E2E 테스트
│       └── test_full_pipeline.py
│
├── webhook/tests/
│   ├── unit/                      # 단위 테스트 (mock 사용)
│   └── integration/               # 통합 테스트 (실제 Redis/DB)
│
├── ingestion/tests/
│   ├── unit/
│   └── integration/
│
└── query/tests/
    ├── unit/
    └── integration/
│
└── scripts/
    ├── init_db.py
    ├── backfill.py
    └── eval_search.py
```

---

## 핵심 설계 원칙

이 프로젝트를 구현할 때 항상 머릿속에 두어야 할 원칙들이다. 각 컴포넌트를 만들 때 이 원칙에 어긋나는지 스스로 점검한다.

### 1. 소스 무관 파이프라인

정규화(NormalizedDocument) 이후의 모든 처리(청킹, 임베딩, 검색, 답변)는 데이터가 Notion에서 왔는지 GitHub에서 왔는지 모른다. 새 소스(Slack, Confluence 등)를 추가할 때 fetcher + normalizer만 구현하면 나머지 파이프라인이 그대로 동작해야 한다.

왜 중요한가: 소스별 분기가 파이프라인 곳곳에 퍼지면 새 소스 추가 비용이 선형이 아니라 지수적으로 증가한다.

### 2. 점진적 고도화 (MVP → Production)

처음부터 모든 것을 만들지 않는다. 아래 순서를 따른다:

- Phase 1: pgvector 단일 DB, 기본 벡터 검색, 단일 LLM 호출
- Phase 2: 하이브리드 검색 + Re-ranking, Slack Bot
- Phase 3: HyDE, 멀티턴, Qdrant 전환, 접근 제어

코드를 작성할 때 Phase 2/3 기능의 인터페이스(ABC, Protocol)는 미리 정의하되, 구현은 Phase 1 수준으로 시작한다.

### 3. Hallucination 구조적 방지

LLM에게 "컨텍스트에 없는 내용은 답하지 마라"를 프롬프트에 반드시 명시한다. 출처가 없는 문장이 답변에 포함되면 경고를 표시한다. 이건 "되면 좋고"가 아니라 시스템의 신뢰성을 결정하는 핵심 요건이다.

### 4. 관찰 가능성 우선

query_logs, ingestion_logs를 Day 1부터 구축한다. "나중에 로깅 붙이자"는 절대 오지 않는 나중이다. 측정하지 않으면 개선할 수 없다.

---

## 기술 스택

| 레이어 | 기술 | 이유 |
|--------|------|------|
| API 프레임워크 | FastAPI | 비동기, 자동 문서화, Pydantic 통합 |
| 언어 | Python 3.13+ | RAG 생태계(LangChain, LlamaIndex) 최다 지원 |
| DB | PostgreSQL 16 + pgvector | 메타데이터 + 벡터를 단일 DB로 운영, 초기 복잡도 최소화 |
| Queue | Redis Streams | 경량, 로컬 개발 용이, SQS 전환 시 인터페이스만 교체 |
| 임베딩 | OpenAI text-embedding-3-small | 비용 효율, 한국어 성능 양호 |
| LLM | Claude Sonnet | 한국어 우수, 긴 컨텍스트, API 비용 합리적 |
| ORM | SQLAlchemy 2.0 | 비동기 지원, Alembic 마이그레이션 통합 |
| 프론트엔드 | Next.js + TailwindCSS | 채팅 UI, SSR, 빠른 개발 |

---

## 컴포넌트별 작업 가이드

세 서비스는 완전히 독립적이다. 서비스 간 Python 임포트는 없다.

### webhook/ 서비스 (Port 8001)

→ `references/ingestion.md` 의 "Webhook 수신" 섹션 참조

핵심 체크리스트:
- 서명 검증 필수 (GitHub: HMAC-SHA256, Notion: 요청 서명)
- 3초 이내 200 응답, 실제 처리는 Redis Streams에 위임
- 의미 없는 이벤트(Notion property 변경만 있는 업데이트)는 큐에 넣지 않는다
- DB 접근 없음 — `models.py`, `database.py` 불필요

### ingestion/ 서비스 (Worker)

→ `references/ingestion.md` 의 "전처리 파이프라인" 섹션 참조

핵심 체크리스트:
- `fetchers/base.py`의 `BaseFetcher` ABC를 상속 구현 (소스 무관 원칙)
- 서비스 내부 임포트만: `from models import Document`, `from schemas import NormalizedDocument`
- 콘텐츠 해시로 변경 여부 확인 후 스킵
- Debounce: 5분 내 동일 doc_id 이벤트 중복 처리 방지
- Alembic 마이그레이션 소스: `ingestion/models.py` 가 정식 스키마 정의

### query/ 서비스 (Port 8002)

→ `references/query-pipeline.md` 참조

핵심 체크리스트:
- 서비스 내부 임포트만: `from models import Document, Chunk`, `from database import get_session`
- `query/models.py`는 ingestion과 동일 테이블을 참조하되 독립 파일로 유지
- 하이브리드 검색: 벡터 0.7 × + 키워드 FTS 0.3 ×
- 프롬프트에 "컨텍스트 없는 내용 답변 금지" 명시

---

## 개발 순서 (권장)

아래 순서대로 작업하면 각 단계에서 동작을 검증할 수 있다.

```
Step 1: 프로젝트 초기화
  - pyproject.toml, docker-compose.yml, .env.example 생성
  - PostgreSQL + pgvector + Redis 컨테이너 설정
  - FastAPI 앱 스켈레톤

Step 2: 데이터 모델 + DB
  - SQLAlchemy 모델 정의 (documents, chunks, logs)
  - Alembic 초기 마이그레이션
  - pgvector extension 활성화

Step 3: Ingestion 파이프라인 (큐 없이 직접 호출로 먼저)
  - Notion Fetcher → Normalizer → Chunker → Embedder
  - GitHub Fetcher 동일 흐름
  - backfill.py 스크립트로 기존 문서 일괄 수집 테스트

Step 4: Query API
  - 벡터 검색 → LLM 합성 → 응답 포맷팅
  - golden_queries로 검색 품질 검증

Step 5: Webhook 수신 + 큐
  - Webhook 라우터 + 서명 검증
  - Redis Streams 연동
  - Worker가 큐에서 소비하여 Ingestion 파이프라인 실행

Step 6: Web UI
  - Next.js 채팅 인터페이스
  - Query API 연동

Step 7: 개선
  - 하이브리드 검색, Re-ranking
  - 피드백 루프, 모니터링
```

---

## 공통 코드 패턴

### 환경 변수 관리

```python
# webhook/config.py
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")

    redis_url: str = "redis://localhost:6379"
    notion_webhook_secret: str
    github_webhook_secret: str

settings = Settings()
```

```python
# ingestion/config.py
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")

    database_url: str = "postgresql+asyncpg://khub:khub_local@localhost:5432/knowledge_hub"
    redis_url: str = "redis://localhost:6379"
    notion_api_key: str
    github_token: str
    openai_api_key: str
    embedding_model: str = "text-embedding-3-small"
    embedding_dimension: int = 1536
    chunk_max_tokens: int = 1000
    chunk_overlap_ratio: float = 0.2

settings = Settings()
```

```python
# query/config.py
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")

    database_url: str = "postgresql+asyncpg://khub:khub_local@localhost:5432/knowledge_hub"
    anthropic_api_key: str
    openai_api_key: str
    embedding_model: str = "text-embedding-3-small"
    embedding_dimension: int = 1536
    llm_model: str = "claude-sonnet-4-20250514"
    search_top_k: int = 20
    rerank_top_k: int = 5
    similarity_threshold: float = 0.7

settings = Settings()
```

### 정규화 문서 모델

```python
# ingestion/schemas.py
from pydantic import BaseModel
from datetime import datetime

class NormalizedDocument(BaseModel):
    doc_id: str                    # "notion_{page_id}" or "github_issue_{number}"
    source: str                    # "notion" | "github"
    source_url: str                # 원본 링크
    title: str
    content_markdown: str
    author: str | None = None
    tags: list[str] = []
    created_at: datetime
    updated_at: datetime
    metadata: dict = {}
```

### Fetcher 인터페이스

```python
# ingestion/fetchers/base.py
from abc import ABC, abstractmethod
from schemas import NormalizedDocument  # ingestion 서비스 내부

class BaseFetcher(ABC):
    @abstractmethod
    async def fetch(self, event_payload: dict) -> NormalizedDocument:
        """Webhook 이벤트를 받아 정규화된 문서를 반환한다."""
        ...

    @abstractmethod
    async def fetch_by_id(self, resource_id: str) -> NormalizedDocument:
        """리소스 ID로 직접 문서를 가져온다 (backfill 용)."""
        ...
```

이 인터페이스를 지키면 새 소스 추가 시 `SlackFetcher(BaseFetcher)`만 구현하면 된다.

---

## 트러블슈팅 가이드

| 문제 | 원인 | 해결 |
|------|------|------|
| Webhook이 안 들어옴 | 서명 검증 실패, URL 오류 | 로컬에서 ngrok으로 테스트, 서명 검증 로그 확인 |
| 임베딩 차원 불일치 | 모델 변경 후 기존 벡터와 차원이 다름 | 모델 변경 시 전체 re-embed 필요 |
| 검색 결과가 부정확 | 청크가 너무 크거나 작음, 임베딩 품질 | chunk_max_tokens 조정, golden_queries로 평가 |
| LLM이 환각(hallucination) | 프롬프트에 제약 누락, 컨텍스트 부족 | 시스템 프롬프트 점검, 검색 top-k 확대 |
| Notion 이벤트 폭주 | 자동저장으로 인한 연속 업데이트 | debounce 윈도우 확인 (기본 5분) |
| 느린 벡터 검색 | 인덱스 미생성, 데이터 증가 | HNSW 인덱스 생성, pgvector → Qdrant 전환 검토 |